package web

import (
	"embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/entities"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/config"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/engine"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/rtapi"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/runner"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/store"
)

//go:embed static
var static embed.FS

type Server struct {
	Cfg      config.Config
	Defaults engine.Config
	Runner   *runner.Runner
	mu       sync.Mutex
	runs     []*runner.Run // newest last, capped
	runMu    sync.Mutex    // one batch at a time
	buildMu  sync.Mutex    // one test ticket build at a time
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, _ := fs.Sub(static, "static")
	mux.Handle("GET /", http.FileServer(http.FS(sub)))
	mux.HandleFunc("GET /api/config", s.getConfig)
	mux.HandleFunc("POST /api/cf/resolve", s.resolveCF)
	mux.HandleFunc("POST /api/run", s.run)
	mux.HandleFunc("GET /api/runs", s.listRuns)
	mux.HandleFunc("GET /api/runs/{id}", s.getRun)
	mux.HandleFunc("GET /api/runs/{id}/export", s.exportRun)
	mux.HandleFunc("POST /api/inspect", s.inspect)
	mux.HandleFunc("POST /api/find", s.find)
	mux.HandleFunc("GET /api/builder/meta", s.builderMeta)
	mux.HandleFunc("POST /api/builder/run", s.builderRun)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) getConfig(w http.ResponseWriter, r *http.Request) {
	cfs, _ := store.CFsByID(s.Runner.RT, s.Defaults.CustomFieldIDs)
	writeJSON(w, 200, map[string]any{
		"rtDb":           s.Cfg.RT.Safe(),
		"kpiDb":          s.Cfg.KPI.Safe(),
		"timezone":       s.Cfg.TimeZone,
		"destTable":      s.Cfg.DestTable,
		"workers":        s.Cfg.DefaultWorkers,
		"kpi":            s.Defaults,
		"customFields":   cfs,
		"attributeNames": engine.AttributeNames,
		"lookupColumns":  store.LookupColumns,
	})
}

func (s *Server) resolveCF(w http.ResponseWriter, r *http.Request) {
	var body struct{ Names []string }
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, 400, err)
		return
	}
	if len(body.Names) == 0 {
		body.Names = engine.AttributeNames
	}
	cfs, err := store.CFsByName(s.Runner.RT, body.Names)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, cfs)
}

func (s *Server) run(w http.ResponseWriter, r *http.Request) {
	var req runner.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, err)
		return
	}
	if !req.DryRun && !s.Cfg.Writable(req.DestTable) {
		writeErr(w, 400, fmt.Errorf("refusing to write to %q: only %q or tables whose name contains \"QA\" are writable", req.DestTable, s.Cfg.DestTable))
		return
	}
	if !s.runMu.TryLock() {
		writeErr(w, 409, fmt.Errorf("another run is in progress"))
		return
	}
	defer s.runMu.Unlock()

	run := s.Runner.Execute(req)
	s.mu.Lock()
	s.runs = append(s.runs, run)
	if len(s.runs) > 30 {
		s.runs = s.runs[len(s.runs)-30:]
	}
	s.mu.Unlock()
	writeJSON(w, 200, run)
}

func (s *Server) findRun(id string) *runner.Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		if r.ID == id {
			return r
		}
	}
	return nil
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	out := []map[string]any{}
	for i := len(s.runs) - 1; i >= 0; i-- {
		x := s.runs[i]
		out = append(out, map[string]any{"id": x.ID, "startedAt": x.StartedAt, "summary": x.Summary, "request": x.Request, "error": x.Error})
	}
	s.mu.Unlock()
	writeJSON(w, 200, out)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	run := s.findRun(r.PathValue("id"))
	if run == nil {
		writeErr(w, 404, fmt.Errorf("run not found"))
		return
	}
	writeJSON(w, 200, run)
}

var csvHeader = []string{"TktId", "Seq", "TxnId", "TxnGroup", "TxnType", "Emitted", "Insert", "InsertError",
	"TktCreatedAt", "TktStatus", "Field", "FromValue", "ToValue", "FromDatetime", "ToDatetime", "Duration", "AbsoluteDuration",
	"ServiceGroup", "RootCause", "SuspectedAreaOfIssue", "RootCauseCategory", "ServiceRootCause"}

func ts(t time.Time) string { return t.UTC().Format(time.DateTime) }

func (s *Server) exportRun(w http.ResponseWriter, r *http.Request) {
	run := s.findRun(r.PathValue("id"))
	if run == nil {
		writeErr(w, 404, fmt.Errorf("run not found"))
		return
	}
	if r.URL.Query().Get("format") == "json" {
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="kpi-qa-%s.json"`, run.ID))
		writeJSON(w, 200, ExportRun(run))
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="kpi-qa-%s.csv"`, run.ID))
	cw := csv.NewWriter(w)
	cw.Write(csvHeader)
	for _, t := range run.Tickets {
		for _, rec := range t.Records {
			k := rec.KPI
			cw.Write([]string{strconv.Itoa(t.TicketID), strconv.Itoa(rec.Seq), strconv.Itoa(rec.TxnID), strconv.Itoa(rec.TxnGroup), rec.TxnType,
				strconv.FormatBool(rec.Emitted), rec.Insert, rec.InsertError,
				ts(k.TktCreatedAt), k.TktStatus, k.Field, k.FromValue, k.ToValue, ts(k.FromDateTime), ts(k.ToDateTime), k.Duration,
				strconv.FormatInt(int64(k.AbsoluteDuration), 10),
				k.ServiceGroup, k.RootCause, k.SuspectedAreaOfIssue, k.RootCauseCategory, k.ServiceRootCause})
		}
	}
	cw.Flush()
}

// RecordView flattens a record for JSON/UI.
type RecordView struct {
	*engine.Record
	TktId                int    `json:"tktId"`
	TktStatus            string `json:"tktStatus"`
	Field                string `json:"field"`
	FromValue            string `json:"fromValue"`
	ToValue              string `json:"toValue"`
	FromDatetime         string `json:"fromDatetime"`
	ToDatetime           string `json:"toDatetime"`
	Duration             string `json:"duration"`
	AbsoluteDuration     int64  `json:"absoluteDuration"`
	ServiceGroup         string `json:"serviceGroup"`
	RootCause            string `json:"rootCause"`
	SuspectedAreaOfIssue string `json:"suspectedAreaOfIssue"`
	RootCauseCategory    string `json:"rootCauseCategory"`
	ServiceRootCause     string `json:"serviceRootCause"`
}

func View(rec *engine.Record) RecordView {
	k := rec.KPI
	return RecordView{Record: rec, TktId: k.TktId, TktStatus: k.TktStatus, Field: k.Field, FromValue: k.FromValue, ToValue: k.ToValue,
		FromDatetime: ts(k.FromDateTime), ToDatetime: ts(k.ToDateTime), Duration: k.Duration, AbsoluteDuration: int64(k.AbsoluteDuration),
		ServiceGroup: k.ServiceGroup, RootCause: k.RootCause, SuspectedAreaOfIssue: k.SuspectedAreaOfIssue,
		RootCauseCategory: k.RootCauseCategory, ServiceRootCause: k.ServiceRootCause}
}

func ExportRun(run *runner.Run) map[string]any {
	type tv struct {
		*runner.TicketResult
		Records []RecordView `json:"records"`
	}
	tickets := []tv{}
	for _, t := range run.Tickets {
		v := tv{TicketResult: t, Records: []RecordView{}}
		for _, r := range t.Records {
			v.Records = append(v.Records, View(r))
		}
		tickets = append(tickets, v)
	}
	return map[string]any{"id": run.ID, "startedAt": run.StartedAt, "request": run.Request, "windowUtc": run.WindowUTC,
		"summary": run.Summary, "error": run.Error, "tickets": tickets}
}

// inspect: one ticket, dry-run, with transactions and a diff against the table.
func (s *Server) inspect(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TicketID     int           `json:"ticketId"`
		CompareTable string        `json:"compareTable"`
		Config       engine.Config `json:"config"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, err)
		return
	}
	tks, err := store.TicketsByID(s.Runner.RT, []int{req.TicketID})
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	if len(tks) == 0 {
		writeErr(w, 404, fmt.Errorf("ticket %d not found", req.TicketID))
		return
	}
	lk, err := store.LoadLookups(s.Runner.RT, req.Config.CustomFieldIDs)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	in, err := runner.LoadInput(s.Runner.RT, tks[0], req.Config)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	res := engine.Calculate(in, req.Config, lk)
	views := []RecordView{}
	for _, rec := range res.Records {
		views = append(views, View(rec))
	}

	type txnView struct {
		ID           int    `json:"id"`
		Group        int    `json:"group"`
		Type         string `json:"type"`
		Field        string `json:"field"`
		FieldName    string `json:"fieldName"`
		OldValue     string `json:"oldValue"`
		NewValue     string `json:"newValue"`
		NewReference int    `json:"newReference"`
		Created      string `json:"created"`
		GapSec       *int64 `json:"gapSec"`
	}
	txns := []txnView{}
	for i, t := range in.Txns {
		name := t.Field
		if id, err := strconv.Atoi(t.Field); err == nil {
			name = lk.CF[id].Name
		}
		old, nw := t.OldValue, t.NewValue
		if t.Field == "Queue" {
			old, nw = queueLabel(lk, old), queueLabel(lk, nw)
		}
		if t.Type == "CustomField" {
			for _, o := range in.OCFVs {
				if o.ID == t.NewReference {
					nw = o.Content
				}
				if o.ID == t.OldReference {
					old = o.Content
				}
			}
		}
		v := txnView{ID: t.ID, Group: t.TxnGroup, Type: t.Type, Field: t.Field, FieldName: name, OldValue: old, NewValue: nw, NewReference: t.NewReference, Created: ts(t.Created)}
		if i > 0 {
			g := int64(t.Created.Sub(in.Txns[i-1].Created).Seconds())
			v.GapSec = &g
		}
		txns = append(txns, v)
	}

	var existing []store.KPIRow
	var diff []map[string]any
	var compareErr string
	if req.CompareTable != "" {
		existing, err = store.ExistingRows(s.Runner.KPI, req.CompareTable, req.TicketID)
		if err != nil {
			compareErr = err.Error()
		} else {
			diff = buildDiff(views, existing)
		}
	}

	t := tks[0]
	writeJSON(w, 200, map[string]any{
		"ticket":       map[string]any{"id": t.ID, "subject": t.Subject, "status": t.Status, "queue": queueLabel(lk, strconv.Itoa(t.Queue)), "created": ts(t.Created), "lastUpdated": ts(t.LastUpdated)},
		"transactions": txns,
		"records":      views,
		"warnings":     res.Warnings,
		"panic":        res.Panic,
		"existing":     existing,
		"diff":         diff,
		"compareError": compareErr,
	})
}

func queueLabel(lk engine.Lookups, id string) string {
	if q, ok := lk.AllQueues[id]; ok {
		if q.Disabled {
			return q.Name + " (disabled)"
		}
		return q.Name
	}
	return id
}

// buildDiff matches on the destination table's primary key
// (TktId, FromValue, ToValue, FromDateTime, ToDateTime) plus Field.
func buildDiff(calc []RecordView, rows []store.KPIRow) []map[string]any {
	key := func(f, fv, tv, fd, td string) string { return strings.Join([]string{f, fv, tv, fd, td}, "\x00") }
	have := map[string]store.KPIRow{}
	for _, r := range rows {
		have[key(r.Field, r.FromValue, r.ToValue, ts(r.FromDateTime), ts(r.ToDateTime))] = r
	}
	out := []map[string]any{}
	seen := map[string]bool{}
	for _, c := range calc {
		if !c.Emitted {
			continue
		}
		k := key(c.Field, c.FromValue, c.ToValue, c.FromDatetime, c.ToDatetime)
		seen[k] = true
		row := map[string]any{"field": c.Field, "fromValue": c.FromValue, "toValue": c.ToValue, "fromDatetime": c.FromDatetime, "toDatetime": c.ToDatetime}
		if e, ok := have[k]; ok {
			var mism []string
			cmp := [][3]string{{"TktStatus", c.TktStatus, e.TktStatus}, {"Duration", c.Duration, e.Duration},
				{"ServiceGroup", c.ServiceGroup, e.ServiceGroup}, {"RootCause", c.RootCause, e.RootCause},
				{"SuspectedAreaOfIssue", c.SuspectedAreaOfIssue, e.SuspectedAreaOfIssue},
				{"RootCauseCategory", c.RootCauseCategory, e.RootCauseCategory}, {"ServiceRootCause", c.ServiceRootCause, e.ServiceRootCause}}
			for _, x := range cmp {
				if x[1] != x[2] {
					mism = append(mism, fmt.Sprintf("%s: calc=%q table=%q", x[0], x[1], x[2]))
				}
			}
			if len(mism) == 0 {
				row["status"] = "match"
			} else {
				row["status"] = "attr_mismatch"
				row["details"] = mism
			}
		} else {
			row["status"] = "missing_in_table"
		}
		out = append(out, row)
	}
	for _, r := range rows {
		k := key(r.Field, r.FromValue, r.ToValue, ts(r.FromDateTime), ts(r.ToDateTime))
		if !seen[k] {
			out = append(out, map[string]any{"field": r.Field, "fromValue": r.FromValue, "toValue": r.ToValue,
				"fromDatetime": ts(r.FromDateTime), "toDatetime": ts(r.ToDateTime), "status": "extra_in_table"})
		}
	}
	return out
}

// find: tickets whose queue, status or custom fields changed, or that were
// created, in a local-time window.
func (s *Server) find(w http.ResponseWriter, r *http.Request) {
	var req struct {
		From     string `json:"from"`
		To       string `json:"to"`
		Create   bool   `json:"create"`
		Queue    bool   `json:"queue"`
		Status   bool   `json:"status"`
		CF       bool   `json:"cf"`
		CFIDs    []int  `json:"cfIds"`
		MatchAll bool   `json:"matchAll"`
		Limit    int    `json:"limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, err)
		return
	}
	loc := s.Runner.Location
	from, e1 := time.ParseInLocation(time.DateTime, strings.TrimSpace(req.From), loc)
	to, e2 := time.ParseInLocation(time.DateTime, strings.TrimSpace(req.To), loc)
	if e1 != nil || e2 != nil {
		writeErr(w, 400, fmt.Errorf("from/to must be YYYY-MM-DD HH:MM:SS"))
		return
	}
	if req.Limit <= 0 {
		req.Limit = 50
	}
	req.Limit = min(req.Limit, 1000)

	res, err := store.FindTickets(s.Runner.RT, store.FindQuery{From: from, To: to, Create: req.Create, Queue: req.Queue,
		Status: req.Status, CF: req.CF, CFIDs: req.CFIDs, MatchAll: req.MatchAll, Limit: req.Limit})
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	lk, err := store.LoadLookups(s.Runner.RT, req.CFIDs)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	meta := map[int]entities.TicketMeta{}
	if ids := make([]int, 0, len(res.Tickets)); len(res.Tickets) > 0 {
		for _, t := range res.Tickets {
			ids = append(ids, t.ID)
		}
		tks, err := store.TicketsByID(s.Runner.RT, ids)
		if err != nil {
			writeErr(w, 500, err)
			return
		}
		for _, t := range tks {
			meta[t.ID] = t
		}
	}
	type row struct {
		store.FoundTicket
		Subject     string   `json:"subject"`
		Status      string   `json:"status"`
		Queue       string   `json:"queue"`
		CFNames     []string `json:"cfNames"`
		QueuePath   []string `json:"queuePath"`
		FirstChange string   `json:"firstChange"`
		LastChange  string   `json:"lastChange"`
	}
	out := []row{}
	for _, t := range res.Tickets {
		m := meta[t.ID]
		v := row{FoundTicket: t, Subject: m.Subject, Status: m.Status, Queue: queueLabel(lk, strconv.Itoa(m.Queue)),
			CFNames: []string{}, QueuePath: []string{}, FirstChange: ts(t.FirstChange), LastChange: ts(t.LastChange)}
		for _, f := range strings.Split(t.CFFields, ",") {
			if id, err := strconv.Atoi(f); err == nil {
				name := lk.CF[id].Name
				if name == "" {
					name = f
				}
				v.CFNames = append(v.CFNames, name)
			}
		}
		for _, mv := range strings.Split(t.QueueMoves, ",") {
			if a, b, ok := strings.Cut(mv, ">"); ok {
				v.QueuePath = append(v.QueuePath, queueLabel(lk, a)+" → "+queueLabel(lk, b))
			}
		}
		out = append(out, v)
	}
	writeJSON(w, 200, map[string]any{"tickets": out, "truncated": res.Truncated, "scannedTxnRange": res.Scanned,
		"windowUtc": [2]string{ts(from), ts(to)}, "limit": req.Limit})
}

// builderMeta: whether test tickets can be created, plus the queues, statuses
// and CF values the builder offers.
func (s *Server) builderMeta(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"rtUrl": s.Cfg.RTRestURL, "enabled": false}
	if c, err := rtapi.New(s.Cfg.RTRestURL, s.Cfg.RTRestToken); err != nil {
		out["reason"] = err.Error()
	} else if user, err := c.Ping(); err != nil {
		out["reason"] = err.Error()
	} else {
		out["enabled"], out["user"] = true, user
	}
	var ids []int
	for _, f := range strings.Split(r.URL.Query().Get("cf"), ",") {
		if id, err := strconv.Atoi(strings.TrimSpace(f)); err == nil {
			ids = append(ids, id)
		}
	}
	queues, err := store.EnabledQueues(s.Runner.RT)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	statuses, err := store.Statuses(s.Runner.RT)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	cfs, err := store.CFsByID(s.Runner.RT, ids)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	vals, err := store.CFValues(s.Runner.RT, ids)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	type cfv struct {
		store.CF
		Values []string `json:"values"`
	}
	cfOut := []cfv{}
	for _, c := range cfs {
		cfOut = append(cfOut, cfv{CF: c, Values: append([]string{}, vals[c.ID]...)})
	}
	out["queues"], out["statuses"], out["customFields"] = queues, statuses, cfOut
	writeJSON(w, 200, out)
}

// TestPrefix marks every ticket the builder creates.
const TestPrefix = "[kpi-qa] "

type builderStep struct {
	WaitSec float64           `json:"waitSec"`
	Queue   string            `json:"queue"`
	Status  string            `json:"status"`
	CFs     map[string]string `json:"cfs"`
	Comment string            `json:"comment"`
}

func (b builderStep) fields() rtapi.Fields {
	f := rtapi.Fields{Queue: b.Queue, Status: b.Status}
	for k, v := range b.CFs {
		if strings.TrimSpace(k) != "" && v != "" {
			if f.CustomFields == nil {
				f.CustomFields = map[string]string{}
			}
			f.CustomFields[k] = v
		}
	}
	return f
}

// builderRun creates one ticket on the local RT and applies the steps in
// order, waiting between them so 2 s transaction grouping can be tested.
func (s *Server) builderRun(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Subject string        `json:"subject"`
		Create  builderStep   `json:"create"`
		Steps   []builderStep `json:"steps"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, err)
		return
	}
	c, err := rtapi.New(s.Cfg.RTRestURL, s.Cfg.RTRestToken)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	if req.Create.Queue == "" {
		writeErr(w, 400, fmt.Errorf("choose a queue for the new ticket"))
		return
	}
	if len(req.Steps) > 20 {
		writeErr(w, 400, fmt.Errorf("at most 20 steps"))
		return
	}
	total := 0.0
	for i, st := range req.Steps {
		if st.WaitSec < 0 || st.WaitSec > 120 {
			writeErr(w, 400, fmt.Errorf("step %d: wait must be 0–120 seconds", i+1))
			return
		}
		total += st.WaitSec
	}
	if total > 300 {
		writeErr(w, 400, fmt.Errorf("total wait is %.0f s: keep it under 300 s", total))
		return
	}
	if !s.buildMu.TryLock() {
		writeErr(w, 409, fmt.Errorf("another test ticket is being built"))
		return
	}
	defer s.buildMu.Unlock()

	type logLine struct {
		Step     int      `json:"step"`
		At       string   `json:"at"`
		Action   string   `json:"action"`
		Messages []string `json:"messages"`
		Error    string   `json:"error,omitempty"`
	}
	log := []logLine{}
	now := func() string { return time.Now().UTC().Format("15:04:05.000") }
	subject := strings.TrimSpace(req.Subject)
	if subject == "" {
		subject = "test " + time.Now().In(s.Runner.Location).Format("2006-01-02 15:04:05")
	}
	cf := req.Create.fields()
	cf.Subject = TestPrefix + strings.TrimPrefix(subject, TestPrefix)
	id, err := c.Create(cf)
	if err != nil {
		log = append(log, logLine{Step: 0, At: now(), Action: "create", Messages: []string{}, Error: err.Error()})
		writeJSON(w, 200, map[string]any{"ticketId": 0, "log": log, "error": err.Error()})
		return
	}
	qname := req.Create.Queue
	if lk, err := store.LoadLookups(s.Runner.RT, nil); err == nil {
		qname = queueLabel(lk, qname)
	}
	log = append(log, logLine{Step: 0, At: now(), Action: "create", Messages: []string{fmt.Sprintf("Ticket %d created in %s", id, qname)}})

	var firstErr string
	for i, st := range req.Steps {
		if st.WaitSec > 0 {
			select {
			case <-time.After(time.Duration(st.WaitSec * float64(time.Second))):
			case <-r.Context().Done():
				return // browser gave up; stop changing the ticket
			}
		}
		line := logLine{Step: i + 1, Action: "update", Messages: []string{}}
		f := st.fields()
		if f.Queue != "" || f.Status != "" || len(f.CustomFields) > 0 {
			msgs, err := c.Update(id, f)
			line.Messages = append(line.Messages, msgs...)
			if err != nil {
				line.Error = err.Error()
			} else if rej := rtapi.Rejected(msgs); len(rej) > 0 {
				// RT answers 200 even when it refuses a change (e.g. a
				// lifecycle transition), so read its messages.
				line.Error = "RT refused: " + strings.Join(rej, "; ")
			}
		}
		if strings.TrimSpace(st.Comment) != "" && line.Error == "" {
			if err := c.Comment(id, st.Comment); err != nil {
				line.Error = err.Error()
			} else {
				line.Messages = append(line.Messages, "Comment added")
			}
		}
		line.At = now()
		log = append(log, line)
		if line.Error != "" {
			firstErr = fmt.Sprintf("step %d: %s", i+1, line.Error)
			break
		}
	}
	writeJSON(w, 200, map[string]any{"ticketId": id, "log": log, "error": firstErr})
}
