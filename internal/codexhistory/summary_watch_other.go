//go:build !linux

package codexhistory

import "context"

type summaryWatch struct{}

func watchSummaryChanges(context.Context, string) *summaryWatch { return nil }
func (*summaryWatch) close()                                    {}
func (*summaryWatch) poll() (map[string]struct{}, bool)         { return nil, false }
