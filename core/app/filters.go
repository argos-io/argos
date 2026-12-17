// Package app: plugin-level Filter and PacketFilter reconciliation, declarative YAML/--set
// matching, stateful reload preservation, and runtime Manifest projection.
package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
)

type filterRuleConfig struct {
	Name     string           `json:"name"`
	Plugin   string           `json:"plugin,omitempty"`
	Priority *int             `json:"priority,omitempty"`
	Stages   []pipeline.Stage `json:"stages,omitempty"`
	Match    pipeline.Matcher `json:"match,omitempty"`
	Enabled  *bool            `json:"enabled,omitempty"`
	Config   map[string]any   `json:"config,omitempty"`
}

type packetFilterRuleConfig struct {
	Name     string                  `json:"name"`
	Plugin   string                  `json:"plugin,omitempty"`
	Priority *int                    `json:"priority,omitempty"`
	Match    transport.PacketMatcher `json:"match,omitempty"`
	Enabled  *bool                   `json:"enabled,omitempty"`
	Config   map[string]any          `json:"config,omitempty"`
}

type managedFilterInstance struct {
	pluginRef   string
	fingerprint string
	interceptor pipeline.Interceptor
	reused      bool
}

type managedPacketFilterInstance struct {
	pluginRef   string
	fingerprint string
	filter      transport.PacketFilter
	reused      bool
}

func registerDefaultFilterSchemas(s *config.Store) {
	if s == nil {
		return
	}
	s.RegisterSchema(
		config.FieldMeta{Path: "filters", Type: "object", Description: "Filter orchestration configuration", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.server", Type: "array", Description: "Server inbound filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.client", Type: "object", Description: "Client filter rules (logical/attempt or per named client)", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.client.logical", Type: "array", Description: "Default client logical call filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.client.attempt", Type: "array", Description: "Default client per-attempt filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.peer", Type: "object", Description: "Peer bidirectional filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.peer.inbound", Type: "array", Description: "Peer inbound filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.peer.outbound", Type: "array", Description: "Peer outbound filter rules", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.packet", Type: "array", Description: "Low-level transport packet filter rules", Mutability: config.MutabilityDynamic},
	)
}

func (a *App) reconcileFilters(ctx context.Context, cfgStore *config.Store) error {
	if cfgStore == nil {
		cfgStore = config.NewStore()
	}

	a.mu.RLock()
	order := append([]*plugin.Descriptor(nil), a.order...)
	instances := make(map[plugin.Ref]plugin.Instance, len(a.instances))
	for k, v := range a.instances {
		instances[k] = v
	}
	prevFactoryFilters := make(map[string]*managedFilterInstance, len(a.factoryFilters))
	for k, v := range a.factoryFilters {
		prevFactoryFilters[k] = v
	}
	prevPacketFilters := make(map[string]*managedPacketFilterInstance, len(a.factoryPacketFilters))
	for k, v := range a.factoryPacketFilters {
		prevPacketFilters[k] = v
	}
	a.mu.RUnlock()

	autoSpecs, autoPackets := a.collectAutoSpecs(order, instances)

	nextFactoryFilters := make(map[string]*managedFilterInstance)
	nextPacketFilters := make(map[string]*managedPacketFilterInstance)
	stopCtx := context.WithoutCancel(ctx)
	var newlyCreated []any
	rollbackCreated := func() {
		for i := len(newlyCreated) - 1; i >= 0; i-- {
			if st, ok := newlyCreated[i].(plugin.Stopper); ok {
				_ = st.Stop(stopCtx)
			}
		}
	}
	var effectiveServerFallback []pipeline.FilterSpec
	var srvMerged [][]pipeline.FilterSpec

	// Phase 1: Prepare and validate ALL stages & factories before committing any live chain.
	if len(a.servers) > 0 {
		srvBaseSpecs, hasExplicit, err := a.buildStageFilters(
			ctx, "filters.server", pipeline.StageServer, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}
		srvMerged = make([][]pipeline.FilterSpec, len(a.servers))
		for i, srv := range a.servers {
			srvMerged[i] = mergeWithLocalSpecs(srvBaseSpecs, srv.LocalFilters(), hasExplicit, pipeline.StageServer)
		}
	} else {
		srvBaseSpecs, _, err := a.buildStageFilters(
			ctx, "filters.server", pipeline.StageServer, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}
		if len(srvBaseSpecs) > 0 {
			effectiveServerFallback = cloneFilterSpecs(srvBaseSpecs)
		}
	}

	clientNames := make([]string, 0, len(a.clients))
	for name := range a.clients {
		clientNames = append(clientNames, name)
	}
	sort.Strings(clientNames)
	type preparedClient struct {
		logical []pipeline.FilterSpec
		attempt []pipeline.FilterSpec
	}
	cliPrepared := make(map[string]preparedClient, len(clientNames))
	for _, name := range clientNames {
		cli := a.clients[name]
		logicalPath := "filters.client.logical"
		if _, hasNamed, _ := extractFilterRuleMaps(cfgStore, "filters.client."+name+".logical"); hasNamed { // errors resurface from buildStageFilters
			logicalPath = "filters.client." + name + ".logical"
		}
		logicalBase, hasLogicalExp, err := a.buildStageFilters(
			ctx, logicalPath, pipeline.StageClientLogical, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}

		attemptPath := "filters.client.attempt"
		if _, hasNamed, _ := extractFilterRuleMaps(cfgStore, "filters.client."+name+".attempt"); hasNamed { // errors resurface from buildStageFilters
			attemptPath = "filters.client." + name + ".attempt"
		}
		attemptBase, hasAttemptExp, err := a.buildStageFilters(
			ctx, attemptPath, pipeline.StageClientAttempt, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}
		cliPrepared[name] = preparedClient{
			logical: mergeWithLocalSpecs(logicalBase, cli.LocalLogicalFilters(), hasLogicalExp, pipeline.StageClientLogical),
			attempt: mergeWithLocalSpecs(attemptBase, cli.LocalAttemptFilters(), hasAttemptExp, pipeline.StageClientAttempt),
		}
	}

	type preparedPeer struct {
		inbound  []pipeline.FilterSpec
		outbound []pipeline.FilterSpec
	}
	peerPrepared := make([]preparedPeer, len(a.peers))
	for i, p := range a.peers {
		inBase, hasInExp, err := a.buildStageFilters(
			ctx, "filters.peer.inbound", pipeline.StagePeerInbound, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}
		outBase, hasOutExp, err := a.buildStageFilters(
			ctx, "filters.peer.outbound", pipeline.StagePeerOutbound, cfgStore,
			order, instances, autoSpecs, prevFactoryFilters, nextFactoryFilters, &newlyCreated,
		)
		if err != nil {
			rollbackCreated()
			return err
		}
		peerPrepared[i] = preparedPeer{
			inbound:  mergeWithLocalSpecs(inBase, p.LocalInboundFilters(), hasInExp, pipeline.StagePeerInbound),
			outbound: mergeWithLocalSpecs(outBase, p.LocalOutboundFilters(), hasOutExp, pipeline.StagePeerOutbound),
		}
	}

	basePackets, hasPacketExp, err := a.buildPacketFilters(
		ctx, "filters.packet", cfgStore, order, instances, autoPackets, prevPacketFilters, nextPacketFilters, &newlyCreated,
	)
	if err != nil {
		rollbackCreated()
		return err
	}

	srvPacketMerged := make([][]transport.PacketFilterSpec, len(a.servers))
	for i, srv := range a.servers {
		srvPacketMerged[i] = mergePacketSpecs(basePackets, srv.LocalPacketFilters(), hasPacketExp)
	}
	cliPacketMerged := make(map[string][]transport.PacketFilterSpec, len(clientNames))
	for _, name := range clientNames {
		cliPacketMerged[name] = mergePacketSpecs(basePackets, a.clients[name].LocalPacketFilters(), hasPacketExp)
	}
	peerPacketMerged := make([][]transport.PacketFilterSpec, len(a.peers))
	for i, p := range a.peers {
		peerPacketMerged[i] = mergePacketSpecs(basePackets, p.LocalPacketFilters(), hasPacketExp)
	}

	// Phase 2: All stages validated; atomically commit all chains & manifest snapshots.
	effectiveMap := make(map[string][]pipeline.FilterSpec)
	if len(a.servers) > 0 {
		for i, srv := range a.servers {
			srv.FilterChain().Replace(srvMerged[i]...)
			if i == 0 {
				effectiveMap[string(pipeline.StageServer)] = srv.FilterChain().Specs()
			} else {
				effectiveMap[fmt.Sprintf("server[%d]", i)] = srv.FilterChain().Specs()
			}
		}
	} else if len(effectiveServerFallback) > 0 {
		effectiveMap[string(pipeline.StageServer)] = effectiveServerFallback
	}

	for _, name := range clientNames {
		cli := a.clients[name]
		prep := cliPrepared[name]
		cli.LogicalFilterChain().Replace(prep.logical...)
		cli.AttemptFilterChain().Replace(prep.attempt...)
		effectiveMap["client."+name+".logical"] = cli.LogicalFilterChain().Specs()
		effectiveMap["client."+name+".attempt"] = cli.AttemptFilterChain().Specs()
	}

	for i, p := range a.peers {
		prep := peerPrepared[i]
		p.InboundFilterChain().Replace(prep.inbound...)
		p.OutboundFilterChain().Replace(prep.outbound...)
		if i == 0 {
			effectiveMap[string(pipeline.StagePeerInbound)] = p.InboundFilterChain().Specs()
			effectiveMap[string(pipeline.StagePeerOutbound)] = p.OutboundFilterChain().Specs()
		} else {
			effectiveMap[fmt.Sprintf("peer[%d].inbound", i)] = p.InboundFilterChain().Specs()
			effectiveMap[fmt.Sprintf("peer[%d].outbound", i)] = p.OutboundFilterChain().Specs()
		}
	}

	for i, srv := range a.servers {
		srv.PacketFilterChain().Replace(srvPacketMerged[i]...)
	}
	for _, name := range clientNames {
		a.clients[name].PacketFilterChain().Replace(cliPacketMerged[name]...)
	}
	for i, p := range a.peers {
		p.PacketFilterChain().Replace(peerPacketMerged[i]...)
	}

	// Any previous factory instances not carried over to next snapshots should be stopped after swap.
	var retiredInterceptors []any
	for k, prev := range prevFactoryFilters {
		cur, kept := nextFactoryFilters[k]
		if !kept || !cur.reused {
			retiredInterceptors = append(retiredInterceptors, prev.interceptor)
		}
	}
	for k, prev := range prevPacketFilters {
		cur, kept := nextPacketFilters[k]
		if !kept || !cur.reused {
			retiredInterceptors = append(retiredInterceptors, prev.filter)
		}
	}

	manifestPackets := clonePacketFilterSpecs(basePackets)
	seenPacketPtrs := make(map[string]struct{}, len(manifestPackets))
	for _, sp := range manifestPackets {
		seenPacketPtrs[sp.Plugin+"|"+sp.Name] = struct{}{}
	}
	appendUniquePackets := func(list []transport.PacketFilterSpec) {
		for _, sp := range list {
			k := sp.Plugin + "|" + sp.Name
			if _, dup := seenPacketPtrs[k]; !dup {
				seenPacketPtrs[k] = struct{}{}
				manifestPackets = append(manifestPackets, sp.Clone())
			}
		}
	}
	for i := range srvPacketMerged {
		appendUniquePackets(srvPacketMerged[i])
	}
	for _, name := range clientNames {
		appendUniquePackets(cliPacketMerged[name])
	}
	for i := range peerPacketMerged {
		appendUniquePackets(peerPacketMerged[i])
	}

	a.mu.Lock()
	a.factoryFilters = nextFactoryFilters
	a.factoryPacketFilters = nextPacketFilters
	a.effectiveFilters = effectiveMap
	a.effectivePacketFilter = manifestPackets
	a.mu.Unlock()

	for _, old := range retiredInterceptors {
		if st, ok := old.(plugin.Stopper); ok {
			_ = st.Stop(stopCtx)
		}
	}
	return nil
}

func (a *App) stopFactoryFilters(ctx context.Context) {
	a.mu.Lock()
	ff := a.factoryFilters
	pf := a.factoryPacketFilters
	a.factoryFilters = make(map[string]*managedFilterInstance)
	a.factoryPacketFilters = make(map[string]*managedPacketFilterInstance)
	a.mu.Unlock()

	for _, m := range ff {
		if m != nil {
			if st, ok := m.interceptor.(plugin.Stopper); ok {
				_ = st.Stop(ctx)
			}
		}
	}
	for _, m := range pf {
		if m != nil {
			if st, ok := m.filter.(plugin.Stopper); ok {
				_ = st.Stop(ctx)
			}
		}
	}
}

func (a *App) collectAutoSpecs(order []*plugin.Descriptor, instances map[plugin.Ref]plugin.Instance) ([]pipeline.FilterSpec, []transport.PacketFilterSpec) {
	var filters []pipeline.FilterSpec
	var packets []transport.PacketFilterSpec

	for _, desc := range order {
		inst, ok := instances[desc.Ref]
		if !ok || inst == nil {
			continue
		}
		if fp, ok := inst.(plugin.FilterProvider); ok {
			for _, sp := range fp.Filters() {
				cp := sp.Clone()
				if cp.Plugin == "" {
					cp.Plugin = desc.Ref.String()
				}
				if cp.Name == "" {
					cp.Name = desc.Ref.Name
				}
				filters = append(filters, cp)
			}
		} else if desc.Ref.Kind == plugin.KindInterceptor {
			if ic, ok := inst.(pipeline.Interceptor); ok {
				filters = append(filters, pipeline.FilterSpec{
					Name:        desc.Ref.Name,
					Plugin:      desc.Ref.String(),
					Priority:    pipeline.PriorityBusiness,
					Interceptor: ic,
				})
			}
		}

		if pfp, ok := inst.(plugin.PacketFilterProvider); ok {
			for _, psp := range pfp.PacketFilters() {
				cp := psp.Clone()
				if cp.Plugin == "" {
					cp.Plugin = desc.Ref.String()
				}
				if cp.Name == "" {
					cp.Name = desc.Ref.Name
				}
				packets = append(packets, cp)
			}
		} else if desc.Ref.Kind == plugin.KindInterceptor {
			if pf, ok := inst.(transport.PacketFilter); ok {
				packets = append(packets, transport.PacketFilterSpec{
					Name:     desc.Ref.Name,
					Plugin:   desc.Ref.String(),
					Priority: pipeline.PriorityBusiness,
					Filter:   pf,
				})
			}
		}
	}

	for _, sp := range a.appFilters {
		filters = append(filters, sp.Clone())
	}
	for _, sp := range a.appPacketFilters {
		packets = append(packets, sp.Clone())
	}
	return filters, packets
}

func (a *App) buildStageFilters(
	ctx context.Context,
	cfgPath string,
	stage pipeline.Stage,
	cfgStore *config.Store,
	order []*plugin.Descriptor,
	instances map[plugin.Ref]plugin.Instance,
	autoSpecs []pipeline.FilterSpec,
	prevFactory map[string]*managedFilterInstance,
	nextFactory map[string]*managedFilterInstance,
	newlyCreated *[]any,
) ([]pipeline.FilterSpec, bool, error) {
	// Collect candidate auto specs matching stage.
	var stageAuto []pipeline.FilterSpec
	for _, sp := range autoSpecs {
		if sp.MatchesStage(stage) {
			stageAuto = append(stageAuto, sp.Clone())
		}
	}

	rawRules, hasExplicit, err := extractFilterRuleMaps(cfgStore, cfgPath)
	if err != nil {
		return nil, true, err
	}
	if !hasExplicit {
		var enabled []pipeline.FilterSpec
		for _, sp := range stageAuto {
			if sp.IsEnabled() && sp.Interceptor != nil {
				enabled = append(enabled, sp)
			}
		}
		pipeline.SortFilterSpecs(enabled)
		return enabled, false, nil
	}

	autoByName := make(map[string]pipeline.FilterSpec, len(stageAuto))
	autoByPlugin := make(map[string]pipeline.FilterSpec, len(stageAuto))
	for _, sp := range stageAuto {
		if sp.Name != "" {
			autoByName[strings.ToLower(sp.Name)] = sp
		}
		if sp.Plugin != "" {
			autoByPlugin[strings.ToLower(sp.Plugin)] = sp
		}
	}

	disabledKeys := make(map[string]struct{})
	consumedKeys := make(map[string]struct{})
	localFactoryKeys := make(map[string]struct{})
	var explicitSpecs []pipeline.FilterSpec

	for idx, rm := range rawRules {
		rule, err := decodeFilterRule(rm)
		if err != nil {
			return nil, true, err
		}
		ruleID := rule.Name
		if ruleID == "" {
			ruleID = fmt.Sprintf("#%d:%s", idx, rule.Plugin)
		}
		trackKey := cfgPath + "|" + ruleID

		markConsumed := func(sp pipeline.FilterSpec, onlyByName bool) {
			if sp.Name != "" {
				consumedKeys["n:"+strings.ToLower(sp.Name)] = struct{}{}
			}
			if !onlyByName && sp.Plugin != "" {
				consumedKeys["p:"+strings.ToLower(sp.Plugin)] = struct{}{}
			}
		}

		// Explicit disable directive?
		if rule.Enabled != nil && !*rule.Enabled {
			if rule.Name != "" {
				disabledKeys["n:"+strings.ToLower(rule.Name)] = struct{}{}
			} else if rule.Plugin != "" {
				disabledKeys["p:"+strings.ToLower(rule.Plugin)] = struct{}{}
			}
			continue
		}

		// Try factory plugin resolution first when Plugin references a FilterFactory.
		if rule.Plugin != "" {
			if ref, inst, ok := resolvePluginByName(order, instances, rule.Plugin); ok {
				if ff, isFactory := inst.(plugin.FilterFactory); isFactory {
					fp := canonicalJSON(rule.Config)
					if _, dup := localFactoryKeys[trackKey]; dup {
						return nil, true, errors.Newf(errors.CodeInvalidArgument,
							"duplicate filter rule %q in %s", ruleID, cfgPath).
							WithRemediation("Give every factory-backed filter rule in a list a unique name.")
					}
					localFactoryKeys[trackKey] = struct{}{}
					var ic pipeline.Interceptor
					if cur, shared := nextFactory[trackKey]; shared {
						// The same config path was already materialized during this reconcile for another
						// client/peer falling back to the shared rule list: share that instance instead of
						// creating (and leaking) a new one per consumer.
						if cur.pluginRef != ref.String() || cur.fingerprint != fp {
							return nil, true, errors.Newf(errors.CodeInternal,
								"filter rule %q in %s resolved inconsistently within one reconcile", ruleID, cfgPath)
						}
						ic = cur.interceptor
					} else {
						var reused bool
						if prev, exists := prevFactory[trackKey]; exists && prev.pluginRef == ref.String() {
							if prev.fingerprint == fp {
								ic = prev.interceptor
								reused = true
							} else if rl, canReload := prev.interceptor.(plugin.Reloader); canReload {
								if err := rl.Reload(ctx, config.NewMapDecoder(rule.Config)); err != nil {
									return nil, true, err
								}
								prev.fingerprint = fp
								ic = prev.interceptor
								reused = true
							} else {
								var err error
								ic, err = ff.NewFilter(ctx, config.NewMapDecoder(rule.Config))
								if err != nil {
									return nil, true, err
								}
								*newlyCreated = append(*newlyCreated, ic)
							}
						} else {
							var err error
							ic, err = ff.NewFilter(ctx, config.NewMapDecoder(rule.Config))
							if err != nil {
								return nil, true, err
							}
							*newlyCreated = append(*newlyCreated, ic)
						}
						nextFactory[trackKey] = &managedFilterInstance{
							pluginRef:   ref.String(),
							fingerprint: fp,
							interceptor: ic,
							reused:      reused,
						}
					}
					prio := pipeline.PriorityBusiness
					if rule.Priority != nil {
						prio = *rule.Priority
					}
					name := rule.Name
					if name == "" {
						name = fmt.Sprintf("%s-%d", ref.Name, idx)
					}
					stages := rule.Stages
					if len(stages) == 0 {
						stages = []pipeline.Stage{stage}
					}
					explicitSpecs = append(explicitSpecs, pipeline.FilterSpec{
						Name:        name,
						Plugin:      ref.String(),
						Priority:    prio,
						Stages:      stages,
						Match:       rule.Match,
						Enabled:     rule.Enabled,
						Interceptor: ic,
					})
					markConsumed(pipeline.FilterSpec{Name: rule.Name, Plugin: ref.String()}, rule.Name != "")
					continue
				}
			}
		}

		// Check if rule modifies/reorders an auto-provided filter spec.
		if base, matched := lookupAutoFilter(autoByName, autoByPlugin, rule); matched {
			cp := base.Clone()
			if rule.Name != "" {
				cp.Name = rule.Name
			}
			if rule.Priority != nil {
				cp.Priority = *rule.Priority
			}
			if len(rule.Stages) > 0 {
				cp.Stages = slices.Clone(rule.Stages)
			}
			cp.Match = mergeMatcher(cp.Match, rule.Match)
			cp.Enabled = rule.Enabled
			explicitSpecs = append(explicitSpecs, cp)
			markConsumed(base, true)
			continue
		}

		// Check if rule references a plain Interceptor plugin instance directly.
		if rule.Plugin != "" {
			if ref, inst, ok := resolvePluginByName(order, instances, rule.Plugin); ok {
				if ic, isInt := inst.(pipeline.Interceptor); isInt {
					prio := pipeline.PriorityBusiness
					if rule.Priority != nil {
						prio = *rule.Priority
					}
					name := rule.Name
					if name == "" {
						name = ref.Name
					}
					stages := rule.Stages
					if len(stages) == 0 {
						stages = []pipeline.Stage{stage}
					}
					sp := pipeline.FilterSpec{
						Name:        name,
						Plugin:      ref.String(),
						Priority:    prio,
						Stages:      stages,
						Match:       rule.Match,
						Enabled:     rule.Enabled,
						Interceptor: ic,
					}
					explicitSpecs = append(explicitSpecs, sp)
					markConsumed(sp, rule.Name != "")
					continue
				}
			}
		}

		return nil, true, errors.Newf(errors.CodeNotFound, "filter rule %q references unknown or incompatible plugin %q", ruleID, rule.Plugin).
			WithRemediation("Register the Filter plugin in Catalog/App before configuring it in filters.")
	}

	// Preserve unmentioned, non-disabled infrastructure (<PriorityBusiness) and tail (>=PriorityBusiness) auto specs.
	var outerAuto, innerAuto []pipeline.FilterSpec
	for _, sp := range stageAuto {
		if !sp.IsEnabled() || sp.Interceptor == nil {
			continue
		}
		if _, dis := disabledKeys["n:"+strings.ToLower(sp.Name)]; dis {
			continue
		}
		if _, dis := disabledKeys["p:"+strings.ToLower(sp.Plugin)]; dis {
			continue
		}
		if _, con := consumedKeys["n:"+strings.ToLower(sp.Name)]; con {
			continue
		}
		if _, con := consumedKeys["p:"+strings.ToLower(sp.Plugin)]; con {
			continue
		}
		if sp.Priority < pipeline.PriorityBusiness {
			outerAuto = append(outerAuto, sp)
		} else {
			innerAuto = append(innerAuto, sp)
		}
	}
	pipeline.SortFilterSpecs(outerAuto)
	pipeline.SortFilterSpecs(innerAuto)

	combined := make([]pipeline.FilterSpec, 0, len(outerAuto)+len(explicitSpecs)+len(innerAuto))
	combined = append(combined, outerAuto...)
	combined = append(combined, explicitSpecs...)
	combined = append(combined, innerAuto...)
	return combined, true, nil
}

func (a *App) buildPacketFilters(
	ctx context.Context,
	cfgPath string,
	cfgStore *config.Store,
	order []*plugin.Descriptor,
	instances map[plugin.Ref]plugin.Instance,
	autoPackets []transport.PacketFilterSpec,
	prevFactory map[string]*managedPacketFilterInstance,
	nextFactory map[string]*managedPacketFilterInstance,
	newlyCreated *[]any,
) ([]transport.PacketFilterSpec, bool, error) {
	rawRules, hasExplicit, err := extractFilterRuleMaps(cfgStore, cfgPath)
	if err != nil {
		return nil, true, err
	}
	if !hasExplicit {
		var enabled []transport.PacketFilterSpec
		for _, sp := range autoPackets {
			if sp.IsEnabled() && sp.Filter != nil {
				enabled = append(enabled, sp.Clone())
			}
		}
		transport.SortPacketFilterSpecs(enabled)
		return enabled, false, nil
	}

	autoByName := make(map[string]transport.PacketFilterSpec, len(autoPackets))
	autoByPlugin := make(map[string]transport.PacketFilterSpec, len(autoPackets))
	for _, sp := range autoPackets {
		if sp.Name != "" {
			autoByName[strings.ToLower(sp.Name)] = sp
		}
		if sp.Plugin != "" {
			autoByPlugin[strings.ToLower(sp.Plugin)] = sp
		}
	}

	disabledKeys := make(map[string]struct{})
	consumedKeys := make(map[string]struct{})
	var explicitSpecs []transport.PacketFilterSpec

	for idx, rm := range rawRules {
		rule, err := decodePacketFilterRule(rm)
		if err != nil {
			return nil, true, err
		}
		ruleID := rule.Name
		if ruleID == "" {
			ruleID = fmt.Sprintf("#%d:%s", idx, rule.Plugin)
		}
		trackKey := cfgPath + "|" + ruleID

		markConsumed := func(sp transport.PacketFilterSpec, onlyByName bool) {
			if sp.Name != "" {
				consumedKeys["n:"+strings.ToLower(sp.Name)] = struct{}{}
			}
			if !onlyByName && sp.Plugin != "" {
				consumedKeys["p:"+strings.ToLower(sp.Plugin)] = struct{}{}
			}
		}

		if rule.Enabled != nil && !*rule.Enabled {
			if rule.Name != "" {
				disabledKeys["n:"+strings.ToLower(rule.Name)] = struct{}{}
			} else if rule.Plugin != "" {
				disabledKeys["p:"+strings.ToLower(rule.Plugin)] = struct{}{}
			}
			continue
		}

		if rule.Plugin != "" {
			if ref, inst, ok := resolvePluginByName(order, instances, rule.Plugin); ok {
				if pff, isFactory := inst.(plugin.PacketFilterFactory); isFactory {
					fp := canonicalJSON(rule.Config)
					if _, dup := nextFactory[trackKey]; dup {
						// buildPacketFilters runs once per reconcile, so an existing key means two rules
						// in this list share a name; overwriting would leak the earlier instance.
						return nil, true, errors.Newf(errors.CodeInvalidArgument,
							"duplicate packet filter rule %q in %s", ruleID, cfgPath).
							WithRemediation("Give every factory-backed packet filter rule a unique name.")
					}
					var pf transport.PacketFilter
					var reused bool
					if prev, exists := prevFactory[trackKey]; exists && prev.pluginRef == ref.String() {
						if prev.fingerprint == fp {
							pf = prev.filter
							reused = true
						} else if rl, canReload := prev.filter.(plugin.Reloader); canReload {
							if err := rl.Reload(ctx, config.NewMapDecoder(rule.Config)); err != nil {
								return nil, true, err
							}
							prev.fingerprint = fp
							pf = prev.filter
							reused = true
						} else {
							var err error
							pf, err = pff.NewPacketFilter(ctx, config.NewMapDecoder(rule.Config))
							if err != nil {
								return nil, true, err
							}
							*newlyCreated = append(*newlyCreated, pf)
						}
					} else {
						var err error
						pf, err = pff.NewPacketFilter(ctx, config.NewMapDecoder(rule.Config))
						if err != nil {
							return nil, true, err
						}
						*newlyCreated = append(*newlyCreated, pf)
					}
					nextFactory[trackKey] = &managedPacketFilterInstance{
						pluginRef:   ref.String(),
						fingerprint: fp,
						filter:      pf,
						reused:      reused,
					}
					prio := pipeline.PriorityBusiness
					if rule.Priority != nil {
						prio = *rule.Priority
					}
					name := rule.Name
					if name == "" {
						name = fmt.Sprintf("%s-%d", ref.Name, idx)
					}
					explicitSpecs = append(explicitSpecs, transport.PacketFilterSpec{
						Name:     name,
						Plugin:   ref.String(),
						Priority: prio,
						Match:    rule.Match.Clone(),
						Enabled:  rule.Enabled,
						Filter:   pf,
					})
					markConsumed(transport.PacketFilterSpec{Name: rule.Name, Plugin: ref.String()}, rule.Name != "")
					continue
				}
			}
		}

		if base, matched := lookupAutoPacketFilter(autoByName, autoByPlugin, rule); matched {
			cp := base.Clone()
			if rule.Name != "" {
				cp.Name = rule.Name
			}
			if rule.Priority != nil {
				cp.Priority = *rule.Priority
			}
			if len(rule.Match.Protocols) > 0 {
				cp.Match.Protocols = slices.Clone(rule.Match.Protocols)
			}
			if len(rule.Match.Directions) > 0 {
				cp.Match.Directions = slices.Clone(rule.Match.Directions)
			}
			cp.Enabled = rule.Enabled
			explicitSpecs = append(explicitSpecs, cp)
			markConsumed(base, true)
			continue
		}

		if rule.Plugin != "" {
			if ref, inst, ok := resolvePluginByName(order, instances, rule.Plugin); ok {
				if pf, isPF := inst.(transport.PacketFilter); isPF {
					prio := pipeline.PriorityBusiness
					if rule.Priority != nil {
						prio = *rule.Priority
					}
					name := rule.Name
					if name == "" {
						name = ref.Name
					}
					sp := transport.PacketFilterSpec{
						Name:     name,
						Plugin:   ref.String(),
						Priority: prio,
						Match:    rule.Match.Clone(),
						Enabled:  rule.Enabled,
						Filter:   pf,
					}
					explicitSpecs = append(explicitSpecs, sp)
					markConsumed(sp, rule.Name != "")
					continue
				}
			}
		}

		return nil, true, errors.Newf(errors.CodeNotFound, "packet filter rule %q references unknown or incompatible plugin %q", ruleID, rule.Plugin).
			WithRemediation("Register a PacketFilterProvider/PacketFilterFactory plugin before configuring it in filters.packet.")
	}

	var unmentioned []transport.PacketFilterSpec
	for _, sp := range autoPackets {
		if !sp.IsEnabled() || sp.Filter == nil {
			continue
		}
		if _, dis := disabledKeys["n:"+strings.ToLower(sp.Name)]; dis {
			continue
		}
		if _, dis := disabledKeys["p:"+strings.ToLower(sp.Plugin)]; dis {
			continue
		}
		if _, con := consumedKeys["n:"+strings.ToLower(sp.Name)]; con {
			continue
		}
		if _, con := consumedKeys["p:"+strings.ToLower(sp.Plugin)]; con {
			continue
		}
		unmentioned = append(unmentioned, sp.Clone())
	}
	transport.SortPacketFilterSpecs(unmentioned)

	combined := make([]transport.PacketFilterSpec, 0, len(explicitSpecs)+len(unmentioned))
	combined = append(combined, explicitSpecs...)
	combined = append(combined, unmentioned...)
	return combined, true, nil
}

func mergeWithLocalSpecs(base, local []pipeline.FilterSpec, hasExplicit bool, stage pipeline.Stage) []pipeline.FilterSpec {
	if !hasExplicit {
		all := make([]pipeline.FilterSpec, 0, len(base)+len(local))
		all = append(all, cloneFilterSpecs(base)...)
		for _, sp := range local {
			if sp.MatchesStage(stage) && sp.IsEnabled() && sp.Interceptor != nil {
				all = append(all, sp.Clone())
			}
		}
		pipeline.SortFilterSpecs(all)
		return all
	}
	var outerLocal, innerLocal []pipeline.FilterSpec
	for _, sp := range local {
		if !sp.MatchesStage(stage) || !sp.IsEnabled() || sp.Interceptor == nil {
			continue
		}
		if sp.Priority < pipeline.PriorityBusiness {
			outerLocal = append(outerLocal, sp.Clone())
		} else {
			innerLocal = append(innerLocal, sp.Clone())
		}
	}
	pipeline.SortFilterSpecs(outerLocal)
	pipeline.SortFilterSpecs(innerLocal)

	out := make([]pipeline.FilterSpec, 0, len(outerLocal)+len(base)+len(innerLocal))
	out = append(out, outerLocal...)
	out = append(out, cloneFilterSpecs(base)...)
	out = append(out, innerLocal...)
	return out
}

func mergePacketSpecs(base, local []transport.PacketFilterSpec, hasExplicit bool) []transport.PacketFilterSpec {
	out := make([]transport.PacketFilterSpec, 0, len(base)+len(local))
	out = append(out, clonePacketFilterSpecs(base)...)
	for _, sp := range local {
		if sp.IsEnabled() && sp.Filter != nil {
			out = append(out, sp.Clone())
		}
	}
	if !hasExplicit {
		transport.SortPacketFilterSpecs(out)
	}
	return out
}

func cloneFilterSpecs(in []pipeline.FilterSpec) []pipeline.FilterSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]pipeline.FilterSpec, len(in))
	for i, sp := range in {
		out[i] = sp.Clone()
	}
	return out
}

func clonePacketFilterSpecs(in []transport.PacketFilterSpec) []transport.PacketFilterSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]transport.PacketFilterSpec, len(in))
	for i, sp := range in {
		out[i] = sp.Clone()
	}
	return out
}

func lookupAutoFilter(byName, byPlugin map[string]pipeline.FilterSpec, rule filterRuleConfig) (pipeline.FilterSpec, bool) {
	if rule.Name != "" {
		if sp, ok := byName[strings.ToLower(rule.Name)]; ok {
			return sp, true
		}
	}
	if rule.Plugin != "" {
		p := strings.ToLower(rule.Plugin)
		if sp, ok := byPlugin[p]; ok {
			return sp, true
		}
		if sp, ok := byPlugin["interceptor/"+p]; ok {
			return sp, true
		}
		if sp, ok := byName[p]; ok {
			return sp, true
		}
	}
	return pipeline.FilterSpec{}, false
}

func lookupAutoPacketFilter(byName, byPlugin map[string]transport.PacketFilterSpec, rule packetFilterRuleConfig) (transport.PacketFilterSpec, bool) {
	if rule.Name != "" {
		if sp, ok := byName[strings.ToLower(rule.Name)]; ok {
			return sp, true
		}
	}
	if rule.Plugin != "" {
		p := strings.ToLower(rule.Plugin)
		if sp, ok := byPlugin[p]; ok {
			return sp, true
		}
		if sp, ok := byPlugin["interceptor/"+p]; ok {
			return sp, true
		}
		if sp, ok := byName[p]; ok {
			return sp, true
		}
	}
	return transport.PacketFilterSpec{}, false
}

func resolvePluginByName(order []*plugin.Descriptor, instances map[plugin.Ref]plugin.Instance, name string) (plugin.Ref, plugin.Instance, bool) {
	target := strings.ToLower(strings.TrimSpace(name))
	if kindStr, nm, hasSlash := strings.Cut(target, "/"); hasSlash {
		ref := plugin.Ref{Kind: plugin.Kind(kindStr), Name: nm}
		if inst, ok := instances[ref]; ok {
			return ref, inst, true
		}
	}
	// Default to KindInterceptor when bare name given, then fall back to exact Name across order.
	refInt := plugin.Ref{Kind: plugin.KindInterceptor, Name: target}
	if inst, ok := instances[refInt]; ok {
		return refInt, inst, true
	}
	for _, desc := range order {
		if strings.EqualFold(desc.Ref.Name, target) {
			if inst, ok := instances[desc.Ref]; ok {
				return desc.Ref, inst, true
			}
		}
	}
	return plugin.Ref{}, nil, false
}

func mergeMatcher(base, override pipeline.Matcher) pipeline.Matcher {
	cp := base.Clone()
	if len(override.Services) > 0 {
		cp.Services = slices.Clone(override.Services)
	}
	if len(override.Methods) > 0 {
		cp.Methods = slices.Clone(override.Methods)
	}
	if len(override.ExcludeMethods) > 0 {
		cp.ExcludeMethods = slices.Clone(override.ExcludeMethods)
	}
	if len(override.Protocols) > 0 {
		cp.Protocols = slices.Clone(override.Protocols)
	}
	if len(override.Patterns) > 0 {
		cp.Patterns = slices.Clone(override.Patterns)
	}
	if len(override.SideEffects) > 0 {
		cp.SideEffects = slices.Clone(override.SideEffects)
	}
	return cp
}

// extractFilterRuleMaps materializes the filter rule list at path, merging numeric-indexed
// overrides (e.g. filters.server.0.priority) into the base list. Malformed rule lists and
// indexes above config.MaxListIndex are rejected with CodeInvalidArgument.
func extractFilterRuleMaps(cfgStore *config.Store, path string) ([]map[string]any, bool, error) {
	if cfgStore == nil {
		return nil, false, nil
	}
	var base []map[string]any
	var baseSource config.SourceKind
	hasBase := false
	if raw, src, ok := cfgStore.LookupSource(path); ok && raw != nil {
		hasBase = true
		baseSource = src
		b, err := json.Marshal(raw)
		if err != nil {
			return nil, true, errors.Wrap(errors.CodeInvalidArgument, "invalid filter rule list at "+path, err).
				WithRemediation("Configure " + path + " as a list of rule objects.")
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		if err := dec.Decode(&base); err != nil {
			return nil, true, errors.Wrap(errors.CodeInvalidArgument, "invalid filter rule list at "+path, err).
				WithRemediation("Configure " + path + " as a list of rule objects (name, plugin, priority, match, config).")
		}
	}

	sub := cfgStore.Sub(path)
	keys := sub.Keys()
	indexed := make(map[int][]string)
	maxIdx := -1
	for _, k := range keys {
		head, _, hasDot := strings.Cut(k, ".")
		if !hasDot {
			continue
		}
		if hasBase {
			if _, keySrc, ok := cfgStore.LookupSource(path + "." + k); ok && keySrc < baseSource {
				continue
			}
		}
		idx, err := strconv.Atoi(head)
		if err != nil || idx < 0 {
			continue
		}
		if idx > config.MaxListIndex {
			return nil, true, errors.Newf(errors.CodeInvalidArgument,
				"filter rule index %d at %s.%s exceeds maximum %d", idx, path, head, config.MaxListIndex).
				WithRemediation("Use contiguous, small rule indexes (e.g. " + path + ".0.name).")
		}
		if idx > maxIdx {
			maxIdx = idx
		}
		indexed[idx] = append(indexed[idx], k)
	}

	if len(indexed) == 0 {
		return base, hasBase, nil
	}
	if maxIdx >= len(base) {
		grown := make([]map[string]any, maxIdx+1)
		copy(grown, base)
		base = grown
	}
	for idx, idxKeys := range indexed {
		if base[idx] == nil {
			base[idx] = make(map[string]any)
		}
		prefix := strconv.Itoa(idx) + "."
		sort.Strings(idxKeys)
		for _, fullKey := range idxKeys {
			rel := strings.TrimPrefix(fullKey, prefix)
			val, _ := sub.Get(fullKey)
			if err := setNestedValue(base[idx], strings.Split(rel, "."), val); err != nil {
				return nil, true, err
			}
		}
	}
	var out []map[string]any
	for _, m := range base {
		if len(m) > 0 {
			out = append(out, m)
		}
	}
	return out, true, nil
}

func setNestedValue(m map[string]any, parts []string, val any) error {
	if len(parts) == 0 {
		return nil
	}
	part := parts[0]
	if len(parts) == 1 {
		m[part] = val
		return nil
	}
	nextPart := parts[1]
	if isListIdx, idx := parseRuleListIndex(nextPart); isListIdx {
		if idx > config.MaxListIndex {
			return errors.Newf(errors.CodeInvalidArgument,
				"filter config list index %d exceeds maximum %d", idx, config.MaxListIndex)
		}
		arr, _ := m[part].([]any)
		for len(arr) <= idx {
			arr = append(arr, nil)
		}
		if len(parts) == 2 {
			arr[idx] = val
			m[part] = arr
			return nil
		}
		childMap, ok := arr[idx].(map[string]any)
		if !ok {
			childMap = make(map[string]any)
			arr[idx] = childMap
		}
		m[part] = arr
		return setNestedValue(childMap, parts[2:], val)
	}
	child, ok := m[part].(map[string]any)
	if !ok {
		child = make(map[string]any)
		m[part] = child
	}
	return setNestedValue(child, parts[1:], val)
}

func parseRuleListIndex(seg string) (bool, int) {
	if seg == "" || len(seg) > 10 {
		return false, 0
	}
	for i := 0; i < len(seg); i++ {
		if seg[i] < '0' || seg[i] > '9' {
			return false, 0
		}
	}
	if len(seg) > 1 && seg[0] == '0' {
		return false, 0
	}
	idx, err := strconv.Atoi(seg)
	if err != nil || idx < 0 {
		return false, 0
	}
	return true, idx
}

func decodeFilterRule(m map[string]any) (filterRuleConfig, error) {
	norm := normalizeRuleMap(m, true)
	raw, err := json.Marshal(norm)
	if err != nil {
		return filterRuleConfig{}, errors.Wrap(errors.CodeInvalidArgument, "invalid filter rule config", err)
	}
	var out filterRuleConfig
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return filterRuleConfig{}, errors.Wrap(errors.CodeInvalidArgument, "failed to decode filter rule config", err)
	}
	return out, nil
}

func decodePacketFilterRule(m map[string]any) (packetFilterRuleConfig, error) {
	norm := normalizeRuleMap(m, false)
	raw, err := json.Marshal(norm)
	if err != nil {
		return packetFilterRuleConfig{}, errors.Wrap(errors.CodeInvalidArgument, "invalid packet filter rule config", err)
	}
	var out packetFilterRuleConfig
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return packetFilterRuleConfig{}, errors.Wrap(errors.CodeInvalidArgument, "failed to decode packet filter rule config", err)
	}
	return out, nil
}

func normalizeRuleMap(m map[string]any, includeStages bool) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	if includeStages {
		if v, ok := out["stages"]; ok {
			out["stages"] = coerceStringSlice(v)
		}
	}
	if rawMatch, ok := out["match"].(map[string]any); ok {
		nm := make(map[string]any, len(rawMatch))
		for k, v := range rawMatch {
			nm[k] = coerceStringSlice(v)
		}
		out["match"] = nm
	}
	return out
}

func coerceStringSlice(v any) any {
	switch tv := v.(type) {
	case string:
		if strings.Contains(tv, ",") {
			parts := strings.Split(tv, ",")
			res := make([]string, 0, len(parts))
			for _, p := range parts {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					res = append(res, trimmed)
				}
			}
			return res
		}
		if strings.TrimSpace(tv) == "" {
			return []string(nil)
		}
		return []string{strings.TrimSpace(tv)}
	case map[string]any:
		type pair struct {
			idx int
			val string
		}
		var pairs []pair
		for k, mv := range tv {
			idx, err := strconv.Atoi(k)
			if err != nil {
				return v
			}
			pairs = append(pairs, pair{idx: idx, val: fmt.Sprint(mv)})
		}
		sort.Slice(pairs, func(i, j int) bool { return pairs[i].idx < pairs[j].idx })
		res := make([]string, 0, len(pairs))
		for _, p := range pairs {
			res = append(res, p.val)
		}
		return res
	default:
		return v
	}
}

func canonicalJSON(v any) string {
	if v == nil {
		return ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(b)
}
