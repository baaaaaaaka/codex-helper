package dashboard

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/e2e/harness"
	"github.com/baaaaaaaka/codex-helper/internal/e2e/steps"
)

func TestDashboardSessionExclusions(t *testing.T) {
	harness.NeedsCLI(t)
	harness.Parallel(t)
	s := harness.NewScenario(t, "DASH-EXCLUSIONS", harness.Options{
		Title:   "Shared directory exclusions take effect in production Teams service after restart",
		Budget:  3 * time.Minute,
		NoStart: true,
		Golden:  harness.GoldenOptions{Skip: "Direct assertions cover directory visibility, restart activation and the exact history delivered; dashboard update times change with the wall clock."},
	})
	defer s.Finish()

	root := s.Env.WorkDir(t, "private-project")
	hidden := localSession(s, filepath.Join(root, "child"), base, "hidden history", "hidden answer")
	sibling := s.Env.WorkDir(t, "private-project-copy")
	visible := localSession(s, sibling, base.Add(time.Hour), "visible history", "visible answer")
	out, code := s.RunCLI(20*time.Second, "history", "exclude", "add", root)
	if code != 0 {
		t.Fatalf("configure directory: exit %d: %s", code, out)
	}
	s.StartSUT()
	control := steps.ReadyControlChat(s)

	ws := command(s, control.ID, "projects", "private-project-copy")
	s.Check("workspace list only shows the sibling", !strings.Contains(ws, "private-project/child") && !strings.Contains(ws, "private-project\\child"), sibling, ws)
	command(s, control.ID, "continue "+hidden.SessionID, "Codex session not found")
	before := chatsNow(s)
	hidden.AppendTurn(t, "hidden live prompt", "", "hidden live answer")
	visible.AppendTurn(t, "visible live prompt", "", "visible live answer")
	work := newChat(s, before, "visible local session creates a work chat")
	_, ok := s.WaitSUTMessage(work.ID, "visible live answer", steps.CommandTimeout)
	s.Check("visible local history mirrors", ok, "visible live answer", strings.Join(s.Transcript(work.ID, 5), "\n"))
	s.Settle(time.Second, 8*time.Second)
	s.Check("hidden local history creates no chat", len(s.Graph.Chats()) == len(before)+1,
		"one additional chat", fmt.Sprint(len(s.Graph.Chats())-len(before)))

	s.StopSUT()
	out, code = s.RunCLI(20*time.Second, "history", "exclude", "remove", root)
	if code != 0 {
		t.Fatalf("remove directory: exit %d: %s", code, out)
	}
	s.StartSUT()
	command(s, control.ID, "projects", "child")
	before = chatsNow(s)
	hidden.AppendTurn(t, "newly visible prompt", "", "newly visible answer")
	exposed := newChat(s, before, "unexcluded session starts mirroring new records")
	_, ok = s.WaitSUTMessage(exposed.ID, "newly visible answer", steps.CommandTimeout)
	s.Check("new records mirror after removing the exclusion", ok,
		"newly visible answer", strings.Join(s.Transcript(exposed.ID, 5), "\n"))
	s.Settle(time.Second, 8*time.Second)
	topic := ""
	for _, chat := range s.Graph.Chats() {
		if chat.ID == exposed.ID {
			topic = chat.Topic
		}
	}
	s.Check("excluded records were not backfilled or used in the title",
		countIn(s, exposed.ID, "hidden history")+countIn(s, exposed.ID, "hidden live prompt") == 0 && strings.Contains(topic, "newly visible prompt"),
		"no hidden history", strings.Join(s.Transcript(exposed.ID, 8), "\n"))
}
