package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/baaaaaaaka/codex-helper/internal/appdirs"
	"github.com/baaaaaaaka/codex-helper/internal/core/lease"
	corestore "github.com/baaaaaaaka/codex-helper/internal/core/store"
	"github.com/baaaaaaaka/codex-helper/internal/helperruntime"
)

const CoreSchemaProbeFlag = "--cxp-core-schema"

func CoreSchemaVersion() int { return corestore.SchemaVersion }

// CheckTeamsRuntimeRecovery is called before an explicit backwards selection.
func CheckTeamsRuntimeRecovery(ctx context.Context, executable, version string) error {
	stateDir, err := appdirs.StateDir()
	if err != nil {
		return err
	}
	anchor, err := planTeamsCoreStore(stateDir)
	if err != nil {
		return err
	}
	info, err := lease.Read(anchor)
	if err != nil {
		return err
	}
	host, err := teamsHostname()
	if err != nil {
		return err
	}
	if !info.Readable(host) {
		return fmt.Errorf("cannot verify runtime %s against Teams store on %s", version, info.DBHost())
	}
	if info.HeadOK && info.Head.State == lease.Claimed {
		return fmt.Errorf("cannot select runtime %s while Teams store startup is in progress", version)
	}
	required, err := corestore.ReadSchemaVersion(ctx, info.DB)
	if errors.Is(err, os.ErrNotExist) && info.CurrentGen == 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot verify the Teams store for runtime %s: %w", version, err)
	}
	out, probeErr := helperruntime.ProbeExecutable(ctx, executable, []string{CoreSchemaProbeFlag}, 0)
	supported, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if probeErr != nil || err != nil || supported < 1 {
		return fmt.Errorf("runtime %s cannot prove that it reads Teams schema %d at %s", version, required, info.DB)
	}
	if supported < required {
		return fmt.Errorf("runtime %s understands Teams schema %d, but %s uses schema %d", version, supported, info.DB, required)
	}
	return nil
}
