package command_test

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/cmd/bbolt/command"
	"go.etcd.io/bbolt/internal/btesting"
	"go.etcd.io/bbolt/internal/common"
)

func TestSurgery_Meta_Validate(t *testing.T) {
	pageSize := 4096
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: pageSize})
	srcPath := db.Path()

	defer requireDBNoChange(t, dbData(t, db.Path()), db.Path())

	// validate the meta pages
	rootCmd := command.NewRootCommand()
	rootCmd.SetArgs([]string{
		"surgery", "meta", "validate", srcPath,
	})
	err := rootCmd.Execute()
	require.NoError(t, err)

	// TODD: add one more case that the validation may fail. We need to
	// make the command output configurable, so that test cases can set
	// a customized io.Writer.
}

func TestSurgery_Meta_Update(t *testing.T) {
	testCases := []struct {
		name     string
		root     common.Pgid
		freelist common.Pgid
		pgid     common.Pgid
	}{
		{
			name: "root changed",
			root: 50,
		},
		{
			name:     "freelist changed",
			freelist: 40,
		},
		{
			name: "pgid changed",
			pgid: 600,
		},
		{
			name:     "both root and freelist changed",
			root:     45,
			freelist: 46,
		},
		{
			name:     "both pgid and freelist changed",
			pgid:     256,
			freelist: 47,
		},
		{
			name:     "all fields changed",
			root:     43,
			freelist: 62,
			pgid:     256,
		},
	}

	for _, tc := range testCases {
		for i := 0; i <= 1; i++ {
			tc := tc
			metaPageId := uint32(i)

			t.Run(tc.name, func(t *testing.T) {
				pageSize := 4096
				db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: pageSize})
				srcPath := db.Path()

				defer requireDBNoChange(t, dbData(t, db.Path()), db.Path())

				var fields []string
				if tc.root != 0 {
					fields = append(fields, fmt.Sprintf("root:%d", tc.root))
				}
				if tc.freelist != 0 {
					fields = append(fields, fmt.Sprintf("freelist:%d", tc.freelist))
				}
				if tc.pgid != 0 {
					fields = append(fields, fmt.Sprintf("pgid:%d", tc.pgid))
				}

				rootCmd := command.NewRootCommand()
				output := filepath.Join(t.TempDir(), "db")
				rootCmd.SetArgs([]string{
					"surgery", "meta", "update", srcPath,
					"--output", output,
					"--meta-page", fmt.Sprintf("%d", metaPageId),
					"--fields", strings.Join(fields, ","),
				})
				err := rootCmd.Execute()
				require.NoError(t, err)

				m, _, err := command.ReadMetaPageAt(output, metaPageId, 4096)
				require.NoError(t, err)

				require.Equal(t, common.Magic, m.Magic())
				require.Equal(t, common.Version, m.Version())

				if tc.root != 0 {
					require.Equal(t, tc.root, m.RootBucket().RootPage())
				}
				if tc.freelist != 0 {
					require.Equal(t, tc.freelist, m.Freelist())
				}
				if tc.pgid != 0 {
					require.Equal(t, tc.pgid, m.Pgid())
				}
			})
		}
	}
}

func TestSurgery_Meta_FirstMetaPageInvalid(t *testing.T) {
	pageSize := 4096
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: pageSize})

	// Zero the first meta page, so that its page size can't be used to
	// locate the second meta page, which is still valid.
	data := dbData(t, db.Path())
	copy(data[:pageSize], make([]byte, pageSize))
	srcPath := filepath.Join(t.TempDir(), "db")
	require.NoError(t, os.WriteFile(srcPath, data, 0600))

	t.Run("validate", func(t *testing.T) {
		r, w, err := os.Pipe()
		require.NoError(t, err)
		stdout := os.Stdout
		os.Stdout = w
		rootCmd := command.NewRootCommand()
		rootCmd.SetArgs([]string{"surgery", "meta", "validate", srcPath})
		err = rootCmd.Execute()
		os.Stdout = stdout
		require.NoError(t, w.Close())
		require.NoError(t, err)
		out, err := io.ReadAll(r)
		require.NoError(t, err)

		require.Contains(t, string(out), "The meta page 0 isn't valid")
		require.Contains(t, string(out), "The meta page 1 is valid!")
	})

	t.Run("update", func(t *testing.T) {
		output := filepath.Join(t.TempDir(), "db")
		rootCmd := command.NewRootCommand()
		rootCmd.SetArgs([]string{
			"surgery", "meta", "update", srcPath,
			"--output", output,
			"--meta-page", "1",
			"--fields", "freelist:40",
		})
		require.NoError(t, rootCmd.Execute())

		require.Equal(t, make([]byte, pageSize), readPage(t, output, 0, pageSize), "the first meta page was modified")
		m, _, err := command.ReadMetaPageAt(output, 1, uint32(pageSize))
		require.NoError(t, err)
		require.NoError(t, m.Validate())
		require.Equal(t, common.Pgid(40), m.Freelist())
	})

	t.Run("update after the first meta page was updated without pageSize", func(t *testing.T) {
		// The first meta page is valid afterwards, but its page size is 0.
		meta0Updated := filepath.Join(t.TempDir(), "db")
		rootCmd := command.NewRootCommand()
		rootCmd.SetArgs([]string{
			"surgery", "meta", "update", srcPath,
			"--output", meta0Updated,
			"--meta-page", "0",
			"--fields", "freelist:40",
		})
		require.NoError(t, rootCmd.Execute())
		m, _, err := command.ReadMetaPageAt(meta0Updated, 0, 0)
		require.NoError(t, err)
		require.NoError(t, m.Validate())
		require.Zero(t, m.PageSize())

		output := filepath.Join(t.TempDir(), "db")
		rootCmd = command.NewRootCommand()
		rootCmd.SetArgs([]string{
			"surgery", "meta", "update", meta0Updated,
			"--output", output,
			"--meta-page", "1",
			"--fields", "freelist:40",
		})
		require.NoError(t, rootCmd.Execute())

		require.Equal(t, readPage(t, meta0Updated, 0, pageSize), readPage(t, output, 0, pageSize), "the first meta page was modified")
		m, _, err = command.ReadMetaPageAt(output, 1, uint32(pageSize))
		require.NoError(t, err)
		require.NoError(t, m.Validate())
		require.Equal(t, common.Pgid(40), m.Freelist())
	})

	t.Run("update with both meta pages invalid", func(t *testing.T) {
		bothInvalid := filepath.Join(t.TempDir(), "db")
		copy(data[pageSize:2*pageSize], make([]byte, pageSize))
		require.NoError(t, os.WriteFile(bothInvalid, data, 0600))

		output := filepath.Join(t.TempDir(), "db")
		rootCmd := command.NewRootCommand()
		rootCmd.SetArgs([]string{
			"surgery", "meta", "update", bothInvalid,
			"--output", output,
			"--meta-page", "1",
			"--fields", "freelist:40",
		})
		require.ErrorContains(t, rootCmd.Execute(), "can't locate the second meta page")
		require.Equal(t, make([]byte, pageSize), readPage(t, output, 0, pageSize), "the first meta page was modified")
	})
}
