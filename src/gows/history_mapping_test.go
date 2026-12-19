package gows

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestAlreadySyncedHistoryMappings(t *testing.T) {
	ctx := context.Background()
	g := maintenanceTestClient(t)
	g.Store.LIDs = g.container.LIDMap
	pn := types.NewJID("199900001", types.DefaultUserServer)
	lid := types.NewJID("90001", types.HiddenUserServer)
	b := &waHistorySync.HistorySync{PhoneNumberToLidMappings: []*waHistorySync.PhoneNumberToLIDMapping{
		{PnJID: proto.String(pn.String()), LidJID: proto.String(lid.String())},
	}}
	// The pinned DownloadHistorySync installs aliases before the checked pass.
	require.NoError(t, g.Store.LIDs.PutManyLIDMappings(ctx, []store.LIDMapping{{PN: pn, LID: lid}}))
	for range 2 {
		require.NoError(t, g.persistHistoryAuxiliary(ctx, b))
		got, err := g.Store.LIDs.GetPNForLID(ctx, lid)
		require.NoError(t, err)
		require.Equal(t, pn, got)
	}
}

func TestHistoricalAliasesRespectCurrentBinding(t *testing.T) {
	ctx := context.Background()
	pn := types.NewJID("19991234", types.DefaultUserServer)
	first := types.NewJID("9876", types.HiddenUserServer)
	second := types.NewJID("9877", types.HiddenUserServer)
	for _, active := range []types.JID{first, second, types.EmptyJID, types.NewJID("9878", types.HiddenUserServer)} {
		t.Run(active.User, func(t *testing.T) {
			g := maintenanceTestClient(t)
			g.Store.LIDs = g.container.LIDMap
			if !active.IsEmpty() {
				require.NoError(t, g.Store.LIDs.PutLIDMapping(ctx, active, pn))
			}
			b := &waHistorySync.HistorySync{}
			for _, l := range []types.JID{first, second, first} {
				b.PhoneNumberToLidMappings = append(b.PhoneNumberToLidMappings, &waHistorySync.PhoneNumberToLIDMapping{PnJID: proto.String(pn.String()), LidJID: proto.String(l.String())})
			}
			err := g.persistHistoryAuxiliary(ctx, b)
			if active == first || active == second {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			got, err := g.Store.LIDs.GetLIDForPN(ctx, pn)
			require.NoError(t, err)
			require.Equal(t, active, got)
		})
	}
}

func TestAmbiguousPhoneOwnersNeverReassigned(t *testing.T) {
	ctx := context.Background()
	g := maintenanceTestClient(t)
	g.Store.LIDs = g.container.LIDMap
	lid := types.NewJID("9876", types.HiddenUserServer)
	b := &waHistorySync.HistorySync{}
	for _, pn := range []string{"1234@s.whatsapp.net", "1235@s.whatsapp.net"} {
		b.PhoneNumberToLidMappings = append(b.PhoneNumberToLidMappings, &waHistorySync.PhoneNumberToLIDMapping{PnJID: proto.String(pn), LidJID: proto.String(lid.String())})
	}
	require.Error(t, g.persistHistoryAuxiliary(ctx, b))
	got, err := g.Store.LIDs.GetPNForLID(ctx, lid)
	require.NoError(t, err)
	require.True(t, got.IsEmpty())
}

func TestHistoryMappingFreshPairAndReplay(t *testing.T) {
	g := maintenanceTestClient(t)
	g.Store.LIDs = g.container.LIDMap
	ctx := context.Background()
	pn := types.NewJID("14777", types.DefaultUserServer)
	lid := types.NewJID("99180", types.HiddenUserServer)
	input := []*waHistorySync.PhoneNumberToLIDMapping{{PnJID: proto.String("14777@c.us"), LidJID: proto.String(lid.String())}}
	for range 2 {
		require.NoError(t, g.verifyHistoryMappings(ctx, input))
		current, err := g.Store.LIDs.GetLIDForPN(ctx, pn)
		require.NoError(t, err)
		require.Equal(t, lid, current)
	}
	input[0].PnJID = proto.String("22222@s.whatsapp.net")
	require.Error(t, g.verifyHistoryMappings(ctx, input))
	got, err := g.Store.LIDs.GetPNForLID(ctx, lid)
	require.NoError(t, err)
	require.Equal(t, pn, got)
}
