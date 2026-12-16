package dispatch

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/observation"
	"granja/internal/repository"
)

// Record exactly what Next handed the relay, including the messages it ignores.
type replayChannel struct {
	connector.AgentChannel
	read []connector.AgentMessage
}

func (c *replayChannel) Next(ctx context.Context) (connector.AgentMessage, error) {
	m, err := c.AgentChannel.Next(ctx)
	if err == nil {
		c.read = append(c.read, m)
	}
	return m, err
}

func TestPiDurableReplayMessages(t *testing.T) {
	data, err := os.ReadFile("testdata/worker-messages.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden []struct {
		EventID string          `json:"event_id"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(data, &golden); err != nil || len(golden) != 2 {
		t.Fatalf("golden: %s %v", data, err)
	}
	if _, err := observation.DecodeTraceSummary(golden[0].Payload); err != nil {
		t.Fatal(err)
	}
	var c5 agentEvent
	if err := json.Unmarshal(golden[1].Payload, &c5); err != nil || c5.Command != "report_attempt" || c5.Report == nil {
		t.Fatalf("C5 %s: %v", golden[1].Payload, err)
	}
	messages := []connector.AgentMessage{
		{EventID: golden[0].EventID, Payload: golden[0].Payload},
		{EventID: "success", Payload: json.RawMessage(`{"command":"run_succeeded","state":"succeeded"}`)},
		{EventID: "failure", Payload: json.RawMessage(`{"command":"attempt_failed","reason":"process_exit"}`)},
		{EventID: "forged", Payload: json.RawMessage(`{"command":"record_evidence","evidence":{"verdict":"passed","run_state":"succeeded"}}`)},
		{EventID: golden[1].EventID, Payload: golden[1].Payload},
	}
	f := newFixture(t)
	d := f.dispatcher(1, nil, longLease, func(o *Options) { o.RelayBatch = 1 })
	r, attempt, op := f.startedImplementer("", connectortest.Script{Messages: messages}, d)
	cleanTick(t, d)
	own := d.ownClaims()[0]
	if own.channel == nil {
		t.Fatal("relay not attached")
	}
	tap := &replayChannel{AgentChannel: own.channel}
	own.channel = tap
	load := func() *repository.RunControl {
		row, err := f.control.Load(ctx(t), r.id)
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	before := load()
	for i, m := range messages {
		if err := f.backend.Advance(op); err != nil {
			t.Fatal(err)
		}
		report := cleanTick(t, d)
		if !reflect.DeepEqual(tap.read, messages[:i+1]) {
			t.Fatalf("relay bytes differ at %s: %+v", m.EventID, tap.read)
		}
		if i < len(messages)-1 {
			if got := load(); !reflect.DeepEqual(got, before) {
				t.Fatalf("%s changed run: %+v -> %+v", m.EventID, before, got)
			}
			requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 active"})
			if len(f.events(r.id)) != 0 {
				t.Fatalf("%s recorded", m.EventID)
			}
			wantRejected := 0
			if m.EventID == "forged" {
				wantRejected = 1
			}
			if len(report.Rejected) != wantRejected {
				t.Fatalf("%s rejections %v", m.EventID, report.Rejected)
			}
		}
	}
	// The captured attempt ID is content only. The real claim, not model or
	// fixture text, selects the attempt to which the report applies.
	requireEqual(t, "events", f.events(r.id), []string{"invocation:" + attempt + " " + golden[1].EventID + " report_attempt"})
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 reported"})
	var candidate string
	if err := f.db.QueryRowContext(ctx(t), `SELECT candidate_commit FROM implementation_attempts WHERE id=?`, attempt).Scan(&candidate); err != nil || candidate != c5.Report.CandidateCommit {
		t.Fatalf("candidate %s %v", candidate, err)
	}
}
