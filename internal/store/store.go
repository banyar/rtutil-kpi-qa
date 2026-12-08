// Package store loads RT data and writes KPI rows. Queries mirror rtdatacore
// v1.0.2, with SQL injection and NULL handling fixed.
package store

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/aggregates"
	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/entities"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/engine"
	gomysql "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type DSN struct {
	Host, Port, User, Password, Database string
}

func (d DSN) String() string {
	// loc=UTC: RT stores UTC, so times round-trip unchanged.
	return fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true&loc=UTC&charset=utf8mb4", d.User, d.Password, d.Host, d.Port, d.Database)
}

func (d DSN) Safe() string { return fmt.Sprintf("%s@%s:%s/%s", d.User, d.Host, d.Port, d.Database) }

func Open(d DSN, maxConns int) (*gorm.DB, error) {
	db, err := gorm.Open(mysql.Open(d.String()), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(maxConns)
	sqlDB.SetMaxIdleConns(maxConns)
	sqlDB.SetConnMaxLifetime(5 * time.Minute)
	return db, sqlDB.Ping()
}

var identRe = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

func ValidIdent(s string) error {
	if !identRe.MatchString(s) {
		return fmt.Errorf("invalid table name %q", s)
	}
	return nil
}

// LookupColumns is the whitelist for --lookup (fixes SQL injection, QA plan A7).
var LookupColumns = []string{"LastUpdated", "Created", "Resolved", "Started", "Due", "Told", "Starts"}

const ticketCols = "id, Status, Queue, Created, LastUpdated, COALESCE(Subject,'') AS Subject, COALESCE(Type,'') AS Type"

func TicketsByRange(db *gorm.DB, from, to time.Time, lookup string) ([]entities.TicketMeta, error) {
	ok := false
	for _, c := range LookupColumns {
		ok = ok || c == lookup
	}
	if !ok {
		return nil, fmt.Errorf("lookup field %q not allowed (use one of %s)", lookup, strings.Join(LookupColumns, ", "))
	}
	var out []entities.TicketMeta
	err := db.Raw("SELECT "+ticketCols+" FROM Tickets WHERE `"+lookup+"` BETWEEN ? AND ? ORDER BY id",
		from.UTC().Format(time.DateTime), to.UTC().Format(time.DateTime)).Scan(&out).Error
	return out, err
}

func TicketsByID(db *gorm.DB, ids []int) ([]entities.TicketMeta, error) {
	var out []entities.TicketMeta
	err := db.Raw("SELECT "+ticketCols+" FROM Tickets WHERE id IN ? ORDER BY id", ids).Scan(&out).Error
	return out, err
}

// Transactions returns the rows GetTxnGroupByTicketID selects, with groups
// assigned in Go.
func Transactions(db *gorm.DB, ticketID int, fields []string) (entities.TransactionCollection, error) {
	var out entities.TransactionCollection
	err := db.Raw(`SELECT id, ObjectId, Type, COALESCE(Field,'') AS Field,
			COALESCE(OldValue,'') AS OldValue, COALESCE(NewValue,'') AS NewValue,
			COALESCE(OldReference,0) AS OldReference, COALESCE(NewReference,0) AS NewReference, Created
		FROM Transactions
		WHERE ObjectType = 'RT::Ticket' AND ObjectId = ? AND (Type = 'Create' OR Field IN ?)
		ORDER BY id`, ticketID, fields).Scan(&out).Error
	if err != nil {
		return nil, err
	}
	engine.AssignGroups(out)
	return out, nil
}

func OCFVs(db *gorm.DB, ticketID int, cfIDs []int) (entities.ObjectCustomFieldValueCollection, error) {
	var out entities.ObjectCustomFieldValueCollection
	err := db.Raw(`SELECT id, ObjectId, CustomField, COALESCE(Content,'') AS Content, Created, LastUpdated, Disabled
		FROM ObjectCustomFieldValues
		WHERE ObjectType = 'RT::Ticket' AND ObjectId = ? AND CustomField IN ? ORDER BY id`, ticketID, cfIDs).Scan(&out).Error
	return out, err
}

type CF struct {
	ID         int    `json:"id"`
	Name       string `json:"name"`
	Type       string `json:"type"`
	LookupType string `json:"lookupType"`
	Disabled   bool   `json:"disabled"`
}

func CFsByID(db *gorm.DB, ids []int) ([]CF, error) {
	var out []CF
	err := db.Raw("SELECT id, Name, Type, LookupType, (Disabled <> 0) AS Disabled FROM CustomFields WHERE id IN ? ORDER BY id", ids).Scan(&out).Error
	return out, err
}

func CFsByName(db *gorm.DB, names []string) ([]CF, error) {
	var out []CF
	err := db.Raw("SELECT id, Name, Type, LookupType, (Disabled <> 0) AS Disabled FROM CustomFields WHERE Name IN ? ORDER BY Name, Disabled, id", names).Scan(&out).Error
	return out, err
}

func LoadLookups(db *gorm.DB, cfIDs []int) (engine.Lookups, error) {
	lk := engine.Lookups{CF: map[int]entities.CustomField{}, Queues: map[string]entities.Queue{}, AllQueues: map[string]entities.Queue{}}
	cfs, err := CFsByID(db, cfIDs)
	if err != nil {
		return lk, err
	}
	for _, c := range cfs {
		if c.LookupType == "RT::Queue-RT::Ticket" {
			lk.CF[c.ID] = entities.CustomField{ID: c.ID, Name: c.Name, Type: c.Type, Disabled: c.Disabled}
		}
	}
	var qs []entities.Queue
	if err := db.Raw("SELECT CAST(id AS CHAR) AS id, Name, COALESCE(Description,'') AS Description, COALESCE(Lifecycle,'') AS Lifecycle, (Disabled <> 0) AS Disabled FROM Queues").Scan(&qs).Error; err != nil {
		return lk, err
	}
	for _, q := range qs {
		lk.AllQueues[q.ID] = q
		if !q.Disabled {
			lk.Queues[q.ID] = q
		}
	}
	return lk, nil
}

// Insert returns "inserted", "duplicate" (MySQL 1062) or "failed".
func Insert(db *gorm.DB, table string, rec *aggregates.KPIRecord) (string, error) {
	err := db.Table(table).Create(rec).Error
	if err == nil {
		return "inserted", nil
	}
	var me *gomysql.MySQLError
	if errors.As(err, &me) && me.Number == 1062 {
		return "duplicate", err
	}
	return "failed", err
}

type KPIRow struct {
	TktId                int       `json:"tktId" gorm:"column:TktId"`
	TktStatus            string    `json:"tktStatus" gorm:"column:TktStatus"`
	Field                string    `json:"field" gorm:"column:Field"`
	FromValue            string    `json:"fromValue" gorm:"column:FromValue"`
	ToValue              string    `json:"toValue" gorm:"column:ToValue"`
	FromDateTime         time.Time `json:"fromDatetime" gorm:"column:FromDateTime"`
	ToDateTime           time.Time `json:"toDatetime" gorm:"column:ToDateTime"`
	Duration             string    `json:"duration" gorm:"column:Duration"`
	ServiceGroup         string    `json:"serviceGroup" gorm:"column:ServiceGroup"`
	RootCause            string    `json:"rootCause" gorm:"column:RootCause"`
	SuspectedAreaOfIssue string    `json:"suspectedAreaOfIssue" gorm:"column:SuspectedAreaOfIssue"`
	RootCauseCategory    string    `json:"rootCauseCategory" gorm:"column:RootCauseCategory"`
	ServiceRootCause     string    `json:"serviceRootCause" gorm:"column:ServiceRootCause"`
	KpiCreatedAt         time.Time `json:"kpiCreatedAt" gorm:"column:KpiCreatedAt"`
}

func ExistingRows(db *gorm.DB, table string, ticketID int) ([]KPIRow, error) {
	if err := ValidIdent(table); err != nil {
		return nil, err
	}
	var out []KPIRow
	err := db.Raw("SELECT TktId, TktStatus, Field, FromValue, ToValue, FromDateTime, ToDateTime, Duration, "+
		"COALESCE(ServiceGroup,'') ServiceGroup, COALESCE(RootCause,'') RootCause, COALESCE(SuspectedAreaOfIssue,'') SuspectedAreaOfIssue, "+
		"COALESCE(RootCauseCategory,'') RootCauseCategory, COALESCE(ServiceRootCause,'') ServiceRootCause, KpiCreatedAt "+
		"FROM `"+table+"` WHERE TktId = ? ORDER BY ToDateTime, Id", ticketID).Scan(&out).Error
	return out, err
}

// TxnIDAtOrAfter returns the first Transactions.id whose Created is at or
// after t. Transactions has no index on Created (23M+ rows), but ids grow with
// time, so a binary search over the primary key needs ~30 point lookups.
func TxnIDAtOrAfter(db *gorm.DB, t time.Time) (int, error) {
	var b struct{ Lo, Hi int }
	if err := db.Raw("SELECT COALESCE(MIN(id),0) AS lo, COALESCE(MAX(id),0) + 1 AS hi FROM Transactions").Scan(&b).Error; err != nil {
		return 0, err
	}
	lo, hi := b.Lo, b.Hi
	at := t.UTC().Format(time.DateTime)
	for lo < hi {
		mid := lo + (hi-lo)/2
		var row struct {
			ID     int
			Before bool
		}
		if err := db.Raw("SELECT id, (Created < ?) AS `before` FROM Transactions WHERE id >= ? ORDER BY id LIMIT 1", at, mid).Scan(&row).Error; err != nil {
			return 0, err
		}
		switch {
		case row.ID == 0:
			hi = mid
		case row.Before:
			lo = row.ID + 1
		default:
			hi = mid
		}
	}
	return lo, nil
}

// MaxFindTxns caps how many Transactions rows one search may scan.
const MaxFindTxns = 3_000_000

type FindQuery struct {
	From, To time.Time // UTC window on Transactions.Created
	Create   bool      // ticket created in the window
	Queue    bool      // Queue changed
	Status   bool      // Status changed
	CF       bool      // any of CFIDs changed
	CFIDs    []int     // custom fields to search and count
	MatchAll bool      // every selected kind must match, not just one
	Limit    int
}

type FoundTicket struct {
	ID            int       `json:"id" gorm:"column:id"`
	Creates       int       `json:"creates" gorm:"column:creates"`
	QueueChanges  int       `json:"queueChanges" gorm:"column:queue_changes"`
	StatusChanges int       `json:"statusChanges" gorm:"column:status_changes"`
	CFChanges     int       `json:"cfChanges" gorm:"column:cf_changes"`
	CFFields      string    `json:"cfFields" gorm:"column:cf_fields"`     // changed CF ids, comma separated
	QueueMoves    string    `json:"queueMoves" gorm:"column:queue_moves"` // "old>new" queue ids, comma separated, in order
	FirstChange   time.Time `json:"firstChange" gorm:"column:first_change"`
	LastChange    time.Time `json:"lastChange" gorm:"column:last_change"`
}

type FindResult struct {
	Tickets   []FoundTicket `json:"tickets"`
	Truncated bool          `json:"truncated"` // more tickets matched than Limit
	Scanned   int           `json:"scannedTxnRange"`
}

// FindTickets lists tickets with matching transactions in the window, newest
// change first.
func FindTickets(db *gorm.DB, q FindQuery) (FindResult, error) {
	res := FindResult{Tickets: []FoundTicket{}}
	if q.CF && len(q.CFIDs) == 0 {
		return res, fmt.Errorf("choose at least one custom field")
	}
	if !q.Create && !q.Queue && !q.Status && !q.CF {
		return res, fmt.Errorf("choose at least one kind of change")
	}
	if !q.To.After(q.From) {
		return res, fmt.Errorf("to must be after from")
	}
	lo, err := TxnIDAtOrAfter(db, q.From)
	if err != nil {
		return res, err
	}
	hi, err := TxnIDAtOrAfter(db, q.To.Add(time.Second))
	if err != nil {
		return res, err
	}
	res.Scanned = hi - lo
	if res.Scanned > MaxFindTxns {
		return res, fmt.Errorf("window covers %d transactions (limit %d): choose a shorter period", res.Scanned, MaxFindTxns)
	}
	if res.Scanned <= 0 {
		return res, nil
	}

	cf := make([]string, 0, len(q.CFIDs))
	for _, id := range q.CFIDs {
		cf = append(cf, fmt.Sprint(id))
	}
	if len(cf) == 0 {
		cf = []string{"-"} // keeps IN (?) valid; never matches
	}
	// Count every kind so the UI shows the whole picture; filter on the
	// selected kinds in HAVING.
	var having []string
	for _, k := range []struct {
		on   bool
		cond string
	}{{q.Create, "creates > 0"}, {q.Queue, "queue_changes > 0"}, {q.Status, "status_changes > 0"}, {q.CF, "cf_changes > 0"}} {
		if k.on {
			having = append(having, k.cond)
		}
	}
	joiner := " OR "
	if q.MatchAll {
		joiner = " AND "
	}
	sql := `SELECT ObjectId AS id,
			SUM(Type = 'Create') AS creates,
			SUM(Field = 'Queue') AS queue_changes,
			SUM(Field = 'Status') AS status_changes,
			SUM(Type = 'CustomField' AND Field IN @cf) AS cf_changes,
			COALESCE(GROUP_CONCAT(DISTINCT CASE WHEN Type = 'CustomField' AND Field IN @cf THEN Field END ORDER BY Field), '') AS cf_fields,
			COALESCE(GROUP_CONCAT(CASE WHEN Field = 'Queue' THEN CONCAT(COALESCE(OldValue,''), '>', COALESCE(NewValue,'')) END ORDER BY id), '') AS queue_moves,
			MIN(Created) AS first_change, MAX(Created) AS last_change
		FROM Transactions
		WHERE id >= @lo AND id < @hi AND ObjectType = 'RT::Ticket'
			AND Created BETWEEN @from AND @to
			AND (Type = 'Create' OR Field IN ('Queue', 'Status') OR (Type = 'CustomField' AND Field IN @cf))
		GROUP BY ObjectId
		HAVING ` + strings.Join(having, joiner) + `
		ORDER BY last_change DESC, id DESC LIMIT @limit`
	var rows []FoundTicket
	err = db.Raw(sql, map[string]any{
		"cf": cf, "lo": lo, "hi": hi, "limit": q.Limit + 1,
		"from": q.From.UTC().Format(time.DateTime), "to": q.To.UTC().Format(time.DateTime),
	}).Scan(&rows).Error
	if err != nil {
		return res, err
	}
	if len(rows) > q.Limit {
		rows, res.Truncated = rows[:q.Limit], true
	}
	res.Tickets = rows
	return res, nil
}

type QueueRef struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// EnabledQueues lists queues a test ticket can be created in or moved to.
func EnabledQueues(db *gorm.DB) ([]QueueRef, error) {
	var out []QueueRef
	err := db.Raw("SELECT id, Name FROM Queues WHERE Disabled = 0 ORDER BY Name").Scan(&out).Error
	return out, err
}

// Statuses lists ticket statuses in use, most common first.
func Statuses(db *gorm.DB) ([]string, error) {
	var out []string
	err := db.Raw("SELECT Status FROM Tickets GROUP BY Status ORDER BY COUNT(*) DESC").Scan(&out).Error
	return out, err
}

// CFValues returns the allowed values of select-type custom fields.
func CFValues(db *gorm.DB, ids []int) (map[int][]string, error) {
	var rows []struct {
		CustomField int
		Name        string
	}
	out := map[int][]string{}
	if len(ids) == 0 {
		return out, nil
	}
	err := db.Raw("SELECT CustomField, Name FROM CustomFieldValues WHERE CustomField IN ? ORDER BY CustomField, SortOrder, Name", ids).Scan(&rows).Error
	seen := map[[2]string]bool{}
	for _, r := range rows {
		k := [2]string{fmt.Sprint(r.CustomField), r.Name}
		if r.Name == "" || seen[k] {
			continue
		}
		seen[k] = true
		out[r.CustomField] = append(out[r.CustomField], r.Name)
	}
	return out, err
}
