package drop

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/urfave/cli/v3"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2/cmd/pgxephemeral/cmdutil"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/dbmanager"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/sliceutil"
)

func New() *cli.Command {
	//nolint:exhaustruct_v5
	return &cli.Command{
		Name:  "drop",
		Usage: "Drop ephemeral databases",
		Flags: []cli.Flag{cmdutil.ConnURLFlag(), cmdutil.IncludeTemplateFlag()},
		MutuallyExclusiveFlags: []cli.MutuallyExclusiveFlags{{
			//nolint:exhaustruct_v5
			Required: true,
			Flags: [][]cli.Flag{ //nolint:exhaustruct_v5
				{
					&cli.StringSliceFlag{
						Name:  "db-name",
						Usage: "Name of the database to drop (repeatable)",
					}, //nolint:exhaustruct_v5
					&cli.BoolFlag{
						Name:  "all",
						Usage: "Drop all ephemeral databases",
					}, //nolint:exhaustruct_v5
				},
			},
		}},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			return cmdutil.Write(drop(ctx, args{
				ConnURL:         cmd.String("conn-url"),
				DatabaseNames:   cmd.StringSlice("db-name"),
				All:             cmd.Bool("all"),
				IncludeTemplate: cmd.Bool("include-template"),
			}))
		},
	}
}

type args struct {
	ConnURL         string
	DatabaseNames   []string
	All             bool
	IncludeTemplate bool
}

func drop(ctx context.Context, args args) (any, error) {
	config, err := pgxpool.ParseConfig(args.ConnURL)
	if err != nil {
		return nil, fmt.Errorf("parse connection URL: %w", err)
	}

	m, err := dbmanager.New(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create database manager: %w", err)
	}
	defer m.Close()

	knownDBs, err := m.ListDBs(ctx)
	if err != nil {
		return nil, fmt.Errorf("list ephemeral databases: %w", err)
	}

	if !args.IncludeTemplate {
		knownDBs = sliceutil.Filter(knownDBs, func(db dbmanager.DBInfo) bool {
			return !db.IsTemplate
		})
	}

	toDrop := make(map[string]dbmanager.DBInfo, len(knownDBs))
	for _, db := range knownDBs {
		toDrop[db.Name] = db
	}

	if !args.All {
		for name := range toDrop {
			if !slices.Contains(args.DatabaseNames, name) {
				delete(toDrop, name)
			}
		}
	}

	if len(toDrop) == 0 {
		return nil, errors.New("no matching databases to drop")
	}

	names := slices.Collect(maps.Keys(toDrop))
	if err := m.DropDBs(ctx, names); err != nil {
		if args.All {
			return nil, fmt.Errorf("drop all selected databases: %w", err)
		}

		return nil, fmt.Errorf("drop selected databases: %w", err)
	}

	return slices.Collect(maps.Values(toDrop)), nil
}
