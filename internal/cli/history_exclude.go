package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

func newHistoryExcludeCmd(root *rootOptions) *cobra.Command {
	cmd := &cobra.Command{Use: "exclude", Short: "Manage directories hidden from CXP history and Teams mirroring"}
	cmd.AddCommand(&cobra.Command{
		Use: "list", Short: "List shared exclusions and built-in TUI exclusions", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, _, err := newRootStore(root, "")
			if err != nil {
				return err
			}
			defer s.Close()
			roots, err := s.SessionExclusions()
			if err != nil {
				return err
			}
			for _, root := range roots {
				fmt.Fprintf(cmd.OutOrStdout(), "shared\t%s\n", root)
			}
			for _, root := range historyTuiExcludedProjectRoots {
				fmt.Fprintf(cmd.OutOrStdout(), "tui\t%s\n", root)
			}
			return nil
		},
	})
	for _, action := range []string{"add", "remove"} {
		cmd.AddCommand(&cobra.Command{
			Use: action + " <directory>", Short: action + " a shared directory exclusion", Args: cobra.ExactArgs(1),
			RunE: func(_ *cobra.Command, args []string) error {
				s, _, err := newRootStore(root, "")
				if err != nil {
					return err
				}
				defer s.Close()
				return s.ChangeSessionExclusion(args[0], action == "add")
			},
		})
	}
	return cmd
}
