package engine

import (
	"strings"
	"testing"
	"time"

	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/entities"
)

// Fixture CF IDs 1..5 = AttributeNames, queues 10 (NOC), 11 (CS), 12 (Old, disabled).
var t0 = time.Date(2026, 12, 1, 7, 30, 0, 0, time.UTC)

func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

func fixtures() (Config, Lookups) {
	cfg := Config{
		CustomFieldIDs: []int{1, 2, 3, 4, 5},
		LookupFields:   []string{"1", "2", "3", "4", "5", "Status", "Queue"},
		ShowCF:         []string{"1", "2", "3", "4"}, // 5 (Service Root Cause) hidden
	}
	lk := Lookups{CF: map[int]entities.CustomField{}, Queues: map[string]entities.Queue{}, AllQueues: map[string]entities.Queue{}}
	for i, n := range AttributeNames {
		lk.CF[i+1] = entities.CustomField{ID: i + 1, Name: n}
	}
	for _, q := range []entities.Queue{{ID: "10", Name: "NOC"}, {ID: "11", Name: "CS"}, {ID: "12", Name: "Old", Disabled: true}} {
		lk.AllQueues[q.ID] = q
		if !q.Disabled {
			lk.Queues[q.ID] = q
		}
	}
	return cfg, lk
}

type b struct {
	txns  entities.TransactionCollection
	ocfvs entities.ObjectCustomFieldValueCollection
	id    int
	fix   bool // Config.FixInitialStatus
}

func newB() *b { return &b{} }
func (x *b) txn(sec int, typ, field, old, nw string, ref int) *b {
	x.id++
	x.txns = append(x.txns, &entities.Transaction{ID: x.id, TktId: 1, Type: typ, Field: field, OldValue: old, NewValue: nw, NewReference: ref, Created: at(sec)})
	return x
}
func (x *b) create() *b                     { return x.txn(0, "Create", "", "", "", 0) }
func (x *b) status(sec int, o, n string) *b { return x.txn(sec, "Status", "Status", o, n, 0) }
func (x *b) queue(sec int, o, n string) *b  { return x.txn(sec, "Set", "Queue", o, n, 0) }
func (x *b) cf(sec, cf int, val string, ocfvID int) *b {
	x.ocfvs = append(x.ocfvs, &entities.ObjectCustomFieldValue{ID: ocfvID, TicketID: 1, CustomFieldID: cf, Content: val, Created: at(sec)})
	return x.txn(sec, "CustomField", itoa(cf), "", "", ocfvID)
}
func itoa(i int) string { return string(rune('0' + i)) }

func (x *b) run(t *testing.T) *Result {
	t.Helper()
	cfg, lk := fixtures()
	cfg.FixInitialStatus = x.fix
	AssignGroups(x.txns)
	r := Calculate(Input{Ticket: entities.TicketMeta{ID: 1, Created: t0, Queue: 10, Status: "new"}, Txns: x.txns, OCFVs: x.ocfvs}, cfg, lk)
	if r.Panic != "" {
		t.Fatalf("engine panic: %s", r.Panic)
	}
	return r
}

func emitted(r *Result) []*Record {
	var out []*Record
	for _, rec := range r.Records {
		if rec.Emitted {
			out = append(out, rec)
		}
	}
	return out
}

func summary(recs []*Record) string {
	var s []string
	for _, r := range recs {
		s = append(s, r.KPI.Field+":"+r.KPI.FromValue+">"+r.KPI.ToValue)
	}
	return strings.Join(s, ", ")
}

func hasWarn(r *Result, kind string) bool {
	for _, w := range r.Warnings {
		if w.Kind == kind {
			return true
		}
	}
	return false
}

func TestAssignGroups(t *testing.T) { // B11: chain of 2s gaps collapses into one group
	x := newB().create().status(10, "new", "open").status(12, "open", "stalled").status(14, "stalled", "open").status(30, "open", "resolved")
	AssignGroups(x.txns)
	got := []int{}
	for _, tx := range x.txns {
		got = append(got, tx.TxnGroup)
	}
	want := []int{1, 2, 2, 2, 3}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("groups = %v, want %v", got, want)
		}
	}
}

func TestB1_CreateOnly(t *testing.T) {
	if r := newB().create().run(t); len(r.Records) != 0 {
		t.Fatalf("want 0 records, got %s", summary(r.Records))
	}
}

func TestB2_NewToOpen(t *testing.T) {
	r := newB().create().status(60, "new", "open").run(t)
	e := emitted(r)
	if len(e) != 1 || summary(e) != "Status:new>open" {
		t.Fatalf("got %s", summary(e))
	}
	if e[0].KPI.Duration != "0d:0h:1m:0s" || !e[0].KPI.FromDateTime.Equal(t0) {
		t.Fatalf("duration %s from %v", e[0].KPI.Duration, e[0].KPI.FromDateTime)
	}
}

func TestB3_Chain(t *testing.T) {
	e := emitted(newB().create().status(60, "new", "open").status(600, "open", "resolved").run(t))
	if summary(e) != "Status:new>open, Status:open>resolved" {
		t.Fatalf("got %s", summary(e))
	}
	if !e[1].KPI.FromDateTime.Equal(e[0].KPI.ToDateTime) {
		t.Fatal("row2.FromDatetime must equal row1.ToDatetime")
	}
}

func TestB4_QueueName(t *testing.T) {
	e := emitted(newB().create().queue(60, "10", "11").run(t))
	if summary(e) != "Queue:NOC>CS" {
		t.Fatalf("got %s", summary(e))
	}
}

func TestB5_StatusAndQueueTogether(t *testing.T) {
	// Queue txn first by id, but lookupfields order puts Status before Queue.
	e := emitted(newB().create().queue(60, "10", "11").status(61, "new", "open").run(t))
	if summary(e) != "Status:new>open, Queue:NOC>CS" {
		t.Fatalf("got %s", summary(e))
	}
}

func TestB7_HiddenCFStillUpdatesAttributes(t *testing.T) {
	r := newB().create().cf(60, 5, "Fiber Cut", 100).status(600, "new", "resolved").run(t)
	if len(r.Records) != 2 || r.Records[0].Emitted {
		t.Fatalf("CF 5 row must exist but not be emitted: %+v", r.Records)
	}
	e := emitted(r)
	if len(e) != 1 || e[0].KPI.ServiceRootCause != "Fiber Cut" {
		t.Fatalf("status row ServiceRootCause = %q", e[0].KPI.ServiceRootCause)
	}
}

func TestB9_ResolveWithRootCause(t *testing.T) {
	e := emitted(newB().create().status(600, "new", "resolved").cf(601, 2, "ONU", 100).run(t))
	var st *Record
	for _, r := range e {
		if r.KPI.Field == "Status" {
			st = r
		}
	}
	if st == nil || st.KPI.RootCause != "ONU" {
		t.Fatalf("status row must carry RootCause=ONU, got %s", summary(e))
	}
}

// Documents current prod behaviour (QA plan B12): initial Status is always "new".
func TestB12_CreatedAsOpen_CurrentBehaviour(t *testing.T) {
	e := emitted(newB().create().status(600, "open", "resolved").run(t))
	if e[0].KPI.FromValue != "new" {
		t.Fatalf("prod reports From=new (bug B12); engine says %q", e[0].KPI.FromValue)
	}
}

// With FixInitialStatus the starting Status comes from the first Status txn.
func TestB12_CreatedAsOpen_Fixed(t *testing.T) {
	x := newB().create().status(600, "open", "resolved")
	x.fix = true
	e := emitted(x.run(t))
	if len(e) != 1 || e[0].KPI.FromValue != "open" || e[0].KPI.ToValue != "resolved" {
		t.Fatalf("want Status:open>resolved, got %s", summary(e))
	}
	// A normal ticket is unchanged by the fix.
	y := newB().create().status(60, "new", "open")
	y.fix = true
	if s := summary(emitted(y.run(t))); s != "Status:new>open" {
		t.Fatalf("fix changed a normal ticket: %s", s)
	}
}

func TestB13_DisabledQueueWarns(t *testing.T) {
	r := newB().create().queue(60, "10", "12").run(t)
	e := emitted(r)
	if e[0].KPI.ToValue != "" || !hasWarn(r, "Data") {
		t.Fatalf("disabled queue should give empty name + Data warning, got %q %v", e[0].KPI.ToValue, r.Warnings)
	}
}

// E4 / QA plan §4.1: an attribute CF missing from customfieldlist panics prod.
func TestMissingAttributeCF_IsProdPanicNotCrash(t *testing.T) {
	cfg, lk := fixtures()
	cfg.CustomFieldIDs = []int{1, 2, 3, 4} // drop "Service Root Cause"
	x := newB().create().status(60, "new", "open")
	AssignGroups(x.txns)
	r := Calculate(Input{Ticket: entities.TicketMeta{ID: 1, Created: t0, Queue: 10}, Txns: x.txns}, cfg, lk)
	if r.Panic != "" || !hasWarn(r, "ProdPanic") || len(r.Records) != 1 {
		t.Fatalf("want 1 record + ProdPanic warning, got panic=%q warnings=%v", r.Panic, r.Warnings)
	}
}

// A CF set within 2s of Create shares group 1 with the Create txn, whose empty
// Field has no snapshot: prod dereferences nil here.
func TestCFAtCreate_SameGroupAsCreate(t *testing.T) {
	r := newB().create().cf(1, 1, "FTTH", 100).run(t)
	if !hasWarn(r, "ProdPanic") {
		t.Fatalf("expected ProdPanic warning, got %v", r.Warnings)
	}
}
