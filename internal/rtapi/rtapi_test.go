package rtapi

import "testing"

func TestRejected(t *testing.T) {
	msgs := []string{
		"Ticket 1: Queue changed from NOC to Customer Support",
		"Ticket 1: You can't change status from 'New' to 'resolved'.",
		"Root Cause N/A changed to Remote Resolve",
		"Permission Denied",
	}
	got := Rejected(msgs)
	if len(got) != 2 || got[0] != msgs[1] || got[1] != msgs[3] {
		t.Fatalf("Rejected = %q", got)
	}
	if r := Rejected([]string{"Ticket 1: Status changed from 'New' to 'In_Progress'"}); len(r) != 0 {
		t.Fatalf("false positive: %q", r)
	}
}

func TestNewNormalisesAndGuards(t *testing.T) {
	c, err := New("http://localhost:8084/REST/2.0/", "token 1-66-abc")
	if err != nil || c.Base != "http://localhost:8084" || c.Token != "1-66-abc" {
		t.Fatalf("New = %+v, %v", c, err)
	}
	if _, err := New("http://rt.example.com", "x"); err == nil {
		t.Fatal("non-local host accepted")
	}
	if _, err := New("http://127.0.0.1:8084", ""); err == nil {
		t.Fatal("empty token accepted")
	}
}
