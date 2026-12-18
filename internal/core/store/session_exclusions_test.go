package store

import (
	"fmt"
	"testing"
)

func TestSessionExclusionDropsMirrorPartsAndPreservesOtherDelivery(t *testing.T) {
	s, _ := openTest(t)
	ctl := newWork(t, s, "control")
	work := newWork(t, s, "s001")
	other := newWork(t, s, "s002")
	url := "https://teams.example/chat/hidden"
	const notifyKey = "mirror:thread@c2:answer:"
	want := map[string]string{
		"mirror:thread:prompt:1":           OutDropped,
		"mirror:thread@c2:answer:1":        OutDropped,
		"mirror:thread@c2:answer:0:file:1": OutDropped,
		"mirror:thread-other:answer:1":     OutQueued,
		"ready:s001:1":                     OutDropped,
		"notify:local:2:1":                 OutDropped,
		"notify:m12345:1":                  OutDropped,
		"announce:2:1":                     OutDropped,
		"turn:10:final:1":                  OutQueued,
		"notify:10:1":                      OutQueued,
		"import:5:progress:1":              OutDropped,
	}
	mustT(t, s.Update(func(tx *Tx) error {
		for conv, msgs := range map[int64][]OutMsg{
			work: {
				{Kind: OutMirror, DeliveryKey: "mirror:thread:prompt:1", Body: "prompt"},
				{Kind: OutMirror, DeliveryKey: "mirror:thread@c2:answer:1", Body: "answer"},
				{Kind: OutMirror, DeliveryKey: "mirror:thread@c2:answer:0:file:1", File: &OutFile{LocalPath: "/fixture/a", Size: 4}},
				{Kind: OutNotice, DeliveryKey: "ready:s001:1", Body: "old ready"},
				{Kind: OutFinal, DeliveryKey: "turn:10:final:1", Body: "direct answer"},
			},
			other: {{Kind: OutMirror, DeliveryKey: "mirror:thread-other:answer:1", Body: "other session"}},
			ctl: {
				{Kind: OutNotice, DeliveryKey: fmt.Sprintf("notify:local:%d:1", work), Body: "local notification"},
				{Kind: OutNotice, DeliveryKey: "notify:m12345:1", Body: url},
				{Kind: OutNotice, DeliveryKey: "notify:10:1", Body: url},
				{Kind: OutNotice, DeliveryKey: "announce:2:1", Body: url},
				{Kind: OutNotice, DeliveryKey: "import:5:progress:1", Body: "local import"},
			},
		} {
			if _, err := tx.Enqueue(conv, msgs); err != nil {
				return err
			}
		}
		if err := tx.AddNotification(PendingNotification{Conv: work, Key: notifyKey, Text: "local final"}); err != nil {
			return err
		}
		if err := tx.AddNotification(PendingNotification{Conv: work, Turn: 10, Text: "direct final"}); err != nil {
			return err
		}
		if err := tx.SuppressImportDelivery(5); err != nil {
			return err
		}
		return tx.SuppressSessionDelivery(work, "thread", "thread@c2", "s001", url)
	}))
	for key, state := range want {
		rows, err := s.OutboxByKeyPrefix(key)
		mustT(t, err)
		if len(rows) != 1 || rows[0].State != state {
			t.Errorf("%s = %#v, want %s", key, rows, state)
		}
	}
	mustT(t, s.Read(func(tx *Tx) error {
		if _, ok, err := tx.Notification(notifyKey); ok || err != nil {
			return fmt.Errorf("excluded notification still exists: %v, %w", ok, err)
		}
		if _, ok, err := tx.Notification("turn:10"); !ok || err != nil {
			return fmt.Errorf("direct Teams notification lost: %v, %w", ok, err)
		}
		return nil
	}))
}
