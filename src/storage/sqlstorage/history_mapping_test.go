package sqlstorage

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

func TestHistoryMappingsRollbackOnConflict(t *testing.T) {
	c := newMaintenanceTestContainer(t)
	ctx := context.Background()
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	var rows []store.LIDMapping
	for i := range 402 {
		l := types.NewJID(fmt.Sprint(440000+i), types.HiddenUserServer)
		p := types.NewJID(fmt.Sprint(660000+i), types.DefaultUserServer)
		rows = append(rows, store.LIDMapping{PN: p, LID: l})
	}
	require.Error(t, h.BindHistoryMappings(ctx, rows, nil))
	require.NoError(t, h.BindHistoryMappings(ctx, rows[:1], rows[:1]))
	bad := append([]store.LIDMapping{}, rows...)
	bad[len(bad)-1].LID = rows[0].LID
	require.Error(t, h.BindHistoryMappings(ctx, bad, bad))
	var n int
	require.NoError(t, c.db.Get(&n, "SELECT COUNT(*) FROM whatsmeow_lid_map"))
	require.Equal(t, 1, n)
	require.NoError(t, h.BindHistoryMappings(ctx, rows, rows))
	require.NoError(t, h.BindHistoryMappings(ctx, rows, nil))
	require.NoError(t, c.db.Get(&n, "SELECT COUNT(*) FROM whatsmeow_lid_map"))
	require.Equal(t, len(rows), n)
}
