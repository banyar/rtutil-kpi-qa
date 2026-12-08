// Package engine is a DB-free port of rtutil-cli's CalculateKPI
// (internal/services/rtdb/kpi.go on branch kpi-dev-up, commit 5527c1d).
//
// The calculation is kept line-for-line equivalent so QA results match what
// `rtutil kpi process` would insert. The only behavioural differences are crash
// guards: where production would dereference a nil snapshot and panic, the
// engine substitutes an empty value and records a ProdPanic warning instead, so
// one bad ticket never stops the batch and QA can see exactly where prod breaks.
package engine

import (
	"fmt"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"time"

	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/aggregates"
	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/entities"
	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/valueobjects"
)

// AttributeNames are the CF names rtdatacore's NewKpiAttribute looks up
// (case-sensitive). A missing one is a nil-pointer panic in production.
var AttributeNames = []string{"Service Group", "Root Cause", "Suspected Area of Issue", "Root Cause Category", "Service Root Cause"}

// Config mirrors the `kpi` section of .rtutil.json.
type Config struct {
	CustomFieldIDs []int    `json:"customfieldlist"`
	LookupFields   []string `json:"lookupfields"`
	ShowCF         []string `json:"showcf"`
	// FixInitialStatus takes a ticket's starting Status from its first Status
	// transaction, as is already done for Queue. Off reproduces prod bug B12
	// (starting Status is always "new").
	FixInitialStatus bool `json:"fixInitialStatus"`
}

// Lookups holds the CF and queue maps that rtutil loads once per run.
type Lookups struct {
	CF        map[int]entities.CustomField // configured CF IDs (incl. disabled, flagged by warnings)
	Queues    map[string]entities.Queue    // enabled queues only, as in prod (qMap)
	AllQueues map[string]entities.Queue    // every queue, for warnings only
}

type Input struct {
	Ticket entities.TicketMeta
	Txns   entities.TransactionCollection // ordered by id, TxnGroup already assigned
	OCFVs  entities.ObjectCustomFieldValueCollection
}

type Record struct {
	Seq        int                  `json:"seq"`
	TxnID      int                  `json:"txnId"`
	TxnGroup   int                  `json:"txnGroup"`
	TxnType    string               `json:"txnType"`
	TxnField   string               `json:"txnField"`
	Emitted    bool                 `json:"emitted"` // false = prod would not insert it (CF not in showcf)
	SkipReason string               `json:"skipReason,omitempty"`
	KPI        aggregates.KPIRecord `json:"-"`

	// Set by the runner.
	Insert      string `json:"insert,omitempty"` // dry-run | inserted | duplicate | failed | skipped
	InsertError string `json:"insertError,omitempty"`
}

type Warning struct {
	Kind    string `json:"kind"` // ProdPanic | Config | Data
	TxnID   int    `json:"txnId,omitempty"`
	Message string `json:"message"`
}

type Result struct {
	TicketID int       `json:"ticketId"`
	Records  []*Record `json:"records"`
	Warnings []Warning `json:"warnings"`
	Panic    string    `json:"panic,omitempty"`
	Stack    string    `json:"stack,omitempty"`
}

func (r *Result) warn(kind string, txnID int, format string, a ...any) {
	r.Warnings = append(r.Warnings, Warning{Kind: kind, TxnID: txnID, Message: fmt.Sprintf(format, a...)})
}

// AssignGroups reproduces the TxnGroup column of rtdatacore's
// GetTxnGroupByTicketID: rows ordered by id; a row whose Created is within 2s
// of the previous row's Created joins that group, otherwise a new group starts.
// Groups start at 1. Done in Go because the SQL relies on the @g user variable,
// whose evaluation order MySQL 8 does not guarantee.
func AssignGroups(txns entities.TransactionCollection) {
	g := 0
	for i, t := range txns {
		if i > 0 {
			prev := txns[i-1].Created
			t.PreviousTxn = prev
			if !t.Created.After(prev.Add(2 * time.Second)) {
				t.TxnGroup = g
				continue
			}
		}
		g++
		t.TxnGroup = g
	}
}

type calc struct {
	cfg Config
	lk  Lookups
	res *Result
}

func (c *calc) cfName(id int) string { return c.lk.CF[id].Name }

func (c *calc) queueName(id string) string {
	if q, ok := c.lk.Queues[id]; ok {
		return q.Name
	}
	if q, ok := c.lk.AllQueues[id]; ok {
		c.res.warn("Data", 0, "queue %s (%q) is disabled: prod writes an empty queue name", id, q.Name)
	} else if id != "" {
		c.res.warn("Data", 0, "queue %s not found: prod writes an empty queue name", id)
	}
	return ""
}

// get returns m[key], or an empty snapshot plus a ProdPanic warning where prod
// would dereference nil.
func (c *calc) get(m map[string]*valueobjects.KpiAttributeSnapshot, key string, txnID int, where string) *valueobjects.KpiAttributeSnapshot {
	if v := m[key]; v != nil {
		return v
	}
	c.res.warn("ProdPanic", txnID, "%s: no snapshot for field %q (production panics here and the whole batch stops)", where, key)
	v := &valueobjects.KpiAttributeSnapshot{}
	m[key] = v
	return v
}

// Calculate returns the KPI records prod would build for one ticket.
func Calculate(in Input, cfg Config, lk Lookups) (res *Result) {
	res = &Result{TicketID: in.Ticket.ID, Records: []*Record{}, Warnings: []Warning{}}
	defer func() {
		if r := recover(); r != nil {
			res.Panic = fmt.Sprint(r)
			res.Stack = string(debug.Stack())
		}
	}()
	c := &calc{cfg: cfg, lk: lk, res: res}
	c.run(in)
	return res
}

func (c *calc) defaultFieldSnapshot(tkt entities.TicketMeta, snap map[string]*valueobjects.KpiAttributeSnapshot) {
	if _, ok := snap["Queue"]; !ok {
		snap["Queue"] = &valueobjects.KpiAttributeSnapshot{Value: c.queueName(strconv.Itoa(tkt.Queue)), CreatedAt: tkt.Created}
	}
	if _, ok := snap["Status"]; !ok {
		snap["Status"] = &valueobjects.KpiAttributeSnapshot{Value: "new", CreatedAt: tkt.Created}
	}
	for _, cf := range c.cfg.CustomFieldIDs {
		name := c.cfName(cf)
		if _, ok := snap[name]; !ok {
			snap[name] = &valueobjects.KpiAttributeSnapshot{Value: "", CreatedAt: tkt.Created}
		}
	}
}

func (c *calc) setupInitState(tkt entities.TicketMeta, txns entities.TransactionCollection, ocfvs entities.ObjectCustomFieldValueCollection) ([]int, map[int][]int, map[string]*valueobjects.KpiAttributeSnapshot) {
	snap := make(map[string]*valueobjects.KpiAttributeSnapshot)
	groupTxnMap := make(map[int][]int)
	order := []int{}

	st := 0
	for i, txn := range txns {
		if txn.Field == "Queue" && snap[txn.Field] == nil {
			snap[txn.Field] = &valueobjects.KpiAttributeSnapshot{Value: c.queueName(txn.OldValue), CreatedAt: tkt.Created}
		}
		if c.cfg.FixInitialStatus && txn.Field == "Status" && snap["Status"] == nil && txn.OldValue != "" {
			snap["Status"] = &valueobjects.KpiAttributeSnapshot{Value: txn.OldValue, CreatedAt: tkt.Created}
		}
		// Prod: initial CF state is taken only when the txn is in group 2.
		if txn.TxnGroup == 2 {
			for _, ocfv := range ocfvs {
				if ocfv.Created.Before(txn.Created) && snap[c.cfName(ocfv.CustomFieldID)] == nil {
					snap[c.cfName(ocfv.CustomFieldID)] = &valueobjects.KpiAttributeSnapshot{Value: ocfv.Content, CreatedAt: tkt.Created}
				}
			}
		}
		if st <= i {
			st = c.orderGroupTxn(i, txns, &order, groupTxnMap)
		}
	}
	c.defaultFieldSnapshot(tkt, snap)
	return order, groupTxnMap, snap
}

func (c *calc) orderGroupTxn(index int, txns entities.TransactionCollection, order *[]int, groupTxnMap map[int][]int) int {
	og := []int{index}
	n := index
	sortTxn := func(i, j int) bool {
		return slices.Index(c.cfg.LookupFields, txns[og[i]].Field) < slices.Index(c.cfg.LookupFields, txns[og[j]].Field)
	}
	for l := index + 1; l < len(txns)+1; l++ {
		if l < len(txns) && txns[l].TxnGroup == txns[index].TxnGroup {
			og = append(og, l)
			index = l
		} else {
			index = l
			break
		}
	}
	sort.Slice(og, sortTxn)
	*order = append(*order, og...)
	groupTxnMap[txns[n].TxnGroup] = og
	return index
}

func (c *calc) run(in Input) {
	tkt, txns := in.Ticket, in.Txns

	for _, id := range c.cfg.CustomFieldIDs {
		cf, ok := c.lk.CF[id]
		switch {
		case !ok:
			c.res.warn("Config", 0, "customfieldlist id %d not found as a ticket CF", id)
		case cf.Disabled:
			c.res.warn("Config", 0, "customfieldlist id %d (%q) is disabled: prod drops it from cfMap", id, cf.Name)
		}
	}

	order, groupTxnMap, snap := c.setupInitState(tkt, txns, in.OCFVs)
	ocfvMap := in.OCFVs.ExtractIdToOCFVMap()

	seq := 0
	for _, si := range order {
		cur := txns[si]
		curField := cur.Field
		if curField == "" {
			continue
		}

		attrs := make(map[string]*valueobjects.KpiAttributeSnapshot, len(snap))
		for k, v := range snap {
			attrs[k] = v
		}

		if curField == "Queue" {
			prev := c.get(attrs, curField, cur.ID, "Queue change")
			attrs[curField] = &valueobjects.KpiAttributeSnapshot{
				OldValue:         prev.Value,
				Value:            c.queueName(cur.NewValue),
				PreviousDatetime: prev.CreatedAt,
				CreatedAt:        cur.Created,
			}
		} else {
			for _, i := range groupTxnMap[cur.TxnGroup] {
				field := txns[i].Field
				var value string
				if curField == field && txns[si].ID != txns[i].ID {
					continue
				}
				if txns[i].Type == "Status" {
					value = txns[i].NewValue
				} else if txns[i].Type == "CustomField" {
					value = ocfvMap[txns[i].NewReference].Content
					id, err := strconv.Atoi(field)
					if err != nil {
						c.res.warn("Data", txns[i].ID, "CF field %q is not numeric", field)
					}
					field = c.cfName(id)
				}
				prev := c.get(attrs, field, txns[i].ID, fmt.Sprintf("group %d sibling txn %d (%s)", cur.TxnGroup, txns[i].ID, txns[i].Type))
				attrs[field] = &valueobjects.KpiAttributeSnapshot{
					OldValue:         prev.Value,
					Value:            value,
					PreviousDatetime: prev.CreatedAt,
					CreatedAt:        cur.Created,
				}
			}
			if curField != "Status" {
				id, err := strconv.Atoi(curField)
				if err != nil {
					c.res.warn("Data", cur.ID, "CF field %q is not numeric", curField)
				}
				curField = c.cfName(id)
			}
		}

		// rtdatacore NewKpiMeta / NewKpiAttribute dereference these keys.
		c.get(attrs, curField, cur.ID, "NewKpiMeta")
		c.get(attrs, "Status", cur.ID, "NewKpiMeta")
		for _, n := range AttributeNames {
			c.get(attrs, n, cur.ID, "NewKpiAttribute")
		}

		kpi := aggregates.KPIRecord{
			KpiMeta:       *valueobjects.NewKpiMeta(attrs, curField, &tkt),
			KpiAttributes: *valueobjects.NewKpiAttribute(attrs),
		}
		snap[curField] = attrs[curField]

		seq++
		rec := &Record{Seq: seq, TxnID: cur.ID, TxnGroup: cur.TxnGroup, TxnType: cur.Type, TxnField: cur.Field, KPI: kpi, Emitted: true}
		if !(cur.Type != "CustomField" || slices.Contains(c.cfg.ShowCF, cur.Field)) {
			rec.Emitted = false
			rec.SkipReason = "CF " + cur.Field + " not in showcf"
		}
		c.res.Records = append(c.res.Records, rec)
	}
}
