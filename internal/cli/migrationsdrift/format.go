package migrationsdrift

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/dburldisplay"
)

// RenderTarget writes a single comparison. The caller receives a display
// URL, a directory and an error with recorded credentials removed.
type RenderTarget func(out io.Writer, url, dir string, doc Document, failure string) error

// ErrReportedFailure marks a completed set of formatted reports containing
// a comparison failure. A client can still decode the other targets.
var ErrReportedFailure = errors.New("comparison failure in drift reports")

type reportedFailure struct{ error }

func (e reportedFailure) Is(target error) bool { return target == ErrReportedFailure }
func (e reportedFailure) Unwrap() error        { return e.error }

func reportStatus(err error) error {
	if err == nil || errors.Is(err, ErrDrifted) {
		return err
	}
	return reportedFailure{err}
}

type targetFormat struct {
	render   RenderTarget
	url, dir string
}

func prepareReports(cmd *cobra.Command, opts options, configs []projectconfig.Config) ([]targetFormat, error) {
	if opts.advice.Prepare == nil {
		return nil, nil
	}
	var formats []targetFormat
	for _, cfg := range configs {
		render, err := opts.advice.Prepare(cmd, cfg)
		if err != nil {
			return nil, err
		}
		if render == nil {
			continue
		}
		effective, err := resolveProjectOptions(cmd, opts, cfg)
		if err != nil {
			return nil, err
		}
		dir := effective.MigrationsDir
		if cfg.Migration.Dir != "" && !cmd.Flags().Changed(migrationsFlag) {
			dir = cfg.Migration.Dir
		}
		formats = append(formats, targetFormat{render: render, url: dburldisplay.Format(effective.DatabaseURL), dir: dburldisplay.RedactRecordedText(cmd.Context(), dir)})
	}
	if len(formats) != 0 && len(formats) != len(configs) {
		return nil, fmt.Errorf("set a drift report format for every target")
	}
	return formats, nil
}

func (f targetFormat) write(ctx context.Context, out io.Writer, result targetResult, err error) error {
	if err == nil {
		err = result.status
	}
	var failure string
	if err != nil && !errors.Is(err, ErrDrifted) {
		failure = dburldisplay.RedactRecordedError(ctx, err).Error()
	}
	return f.render(out, f.url, f.dir, result.document, failure)
}
