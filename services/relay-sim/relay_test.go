// These tests exercise the actual ibc-go v8 state machines in isolated SimApps.
// The only listeners are httptest servers on loopback. No wallet is imported.
package relaysim

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	coretypes "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	transfer "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channeltypes "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	ibctesting "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
)

type object = map[string]any

// Adapt SimApp's actual keeper state and ABCI query result to the limited REST
// and Comet methods used by the planner. The chain does not advance while the
// CLI runs. A missing field or unexpected path is a test failure.
func node(t *testing.T, ep *ibctesting.Endpoint, id int, seq uint64) object {
	t.Helper()
	c := ep.Chain
	keeper := c.App.GetIBCKeeper()
	ctx := c.GetContext()
	app := c.App.AppCodec()
	client := ep.GetClientState()
	latest := client.GetLatestHeight()
	conn := ep.GetConnection()
	channel := ep.GetChannel()
	channelPath := "/ibc/core/channel/v1/channels/" + ep.ChannelID + "/ports/transfer"
	prefix := "/ibc/core/client/v1/"
	_, received := keeper.ChannelKeeper.GetPacketReceipt(ctx, "transfer", ep.ChannelID, seq)
	rest := map[string]object{
		channelPath: {"channel": json.RawMessage(app.MustMarshalJSON(&channel))},
		channelPath + "/packet_receipts/" + fmt.Sprint(seq):      {"received": received},
		channelPath + "/packet_commitments/" + fmt.Sprint(seq):   {"commitment": keeper.ChannelKeeper.GetPacketCommitment(ctx, "transfer", ep.ChannelID, seq)},
		"/ibc/core/connection/v1/connections/" + ep.ConnectionID: {"connection": json.RawMessage(app.MustMarshalJSON(&conn))},
		prefix + "client_status/" + ep.ClientID:                  {"status": keeper.ClientKeeper.GetClientStatus(ctx, client, ep.ClientID)},
		prefix + "client_states/" + ep.ClientID:                  {"client_state": json.RawMessage(app.MustMarshalJSON(client))},
		fmt.Sprintf("%sconsensus_states/%s/revision/%d/height/%d", prefix, ep.ClientID, latest.GetRevisionNumber(), latest.GetRevisionHeight()): {
			"consensus_state": json.RawMessage(app.MustMarshalJSON(ep.GetConsensusState(latest))),
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			value, ok := rest[r.URL.Path]
			if !ok {
				t.Errorf("unexpected REST path %s", r.URL.Path)
				http.NotFound(w, r)
				return
			}
			if err := json.NewEncoder(w).Encode(value); err != nil {
				t.Error(err)
			}
			return
		}
		var req struct {
			Method string
			Params struct {
				Data, Height, Path string
				Prove              bool
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "invalid RPC", 400)
			return
		}
		var result any
		switch req.Method {
		case "block":
			header := object{"chain_id": c.ChainID, "height": fmt.Sprint(c.CurrentHeader.Height), "time": c.CurrentHeader.Time.UTC()}
			result = object{"block": object{"header": header}}
		case "abci_query":
			h, err := strconv.ParseInt(req.Params.Height, 10, 64)
			data, decodeErr := hex.DecodeString(req.Params.Data)
			if err != nil || decodeErr != nil || h < 1 || !req.Params.Prove || req.Params.Path != "/store/ibc/key" {
				t.Error("expected height-pinned IBC proof request")
				http.Error(w, "bad query", 400)
				return
			}
			res, err := c.App.Query(ctx.Context(), &abci.RequestQuery{Path: req.Params.Path, Data: data, Height: h, Prove: true})
			if err != nil {
				t.Error(err)
				http.Error(w, "query failed", 500)
				return
			}
			raw, err := cmtjson.Marshal(coretypes.ResultABCIQuery{Response: *res})
			if err != nil {
				t.Error(err)
				http.Error(w, "encoding failed", 500)
				return
			}
			result = json.RawMessage(raw)
		default:
			t.Error("unexpected RPC method")
			http.Error(w, "wrong method", 400)
			return
		}
		if err := json.NewEncoder(w).Encode(object{"id": 1, "jsonrpc": "2.0", "result": result}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	return object{"id": id, "hrp": "cosmos", "network": c.ChainID, "channel": ep.ChannelID, "client": ep.ClientID,
		"connection": ep.ConnectionID, "rpc": server.URL, "rest": server.URL}
}

func prepare(t *testing.T, path *ibctesting.Path, send *abci.ExecTxResult, action string, ack []byte) *abci.ExecTxResult {
	t.Helper()
	p, err := ibctesting.ParsePacketFromEvents(send.Events)
	require.NoError(t, err)
	dir := t.TempDir()
	write := func(name string, value any) string {
		data, err := json.Marshal(value)
		require.NoError(t, err)
		file := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(file, data, 0600))
		return file
	}
	route := write("route.json", object{"source": node(t, path.EndpointA, 1, p.Sequence), "destination": node(t, path.EndpointB, 2, p.Sequence)})
	var event abci.Event
	for _, e := range send.Events {
		if e.Type == channeltypes.EventTypeSendPacket {
			event = e
		}
	}
	require.NotEmpty(t, event.Type)
	signing := path.EndpointA.Chain
	if action == "recv" {
		signing = path.EndpointB.Chain
	}
	signer := signing.SenderAccount.GetAddress().String()
	file := filepath.Join(dir, "unsigned.json")
	args := []string{"-BEs", filepath.Join(os.Getenv("INDEXER_ROOT"), "tools", "packet.py"), action, route,
		write("event.json", event), signer, "--fee", "1stake", "--gas-limit", "500000", "--write-unsigned", file}
	if ack != nil {
		args = append(args, "--ack", base64.StdEncoding.EncodeToString(ack))
	}
	cmd := exec.Command("python3", args...)
	cmd.Dir = dir
	result, err := cmd.CombinedOutput()
	require.NoError(t, err, "planner failed: %s", result)
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	tx, err := signing.TxConfig.TxJSONDecoder()(data)
	require.NoError(t, err, "Cosmos SDK JSON decoding")
	msgs := tx.GetMsgs()
	require.Len(t, msgs, 1)
	checkSubmission(t, signing, result, tx)
	// ibctesting signs with the test app's in-memory account and its own
	// fee policy. We exercise the exact message, including the proof bytes.
	receipt, err := signing.SendMsgs(msgs...)
	require.NoError(t, err, "%s rejected by ibc-go", action)
	t.Logf("ibc-go committed %T for sequence %d on %s", msgs[0], p.Sequence, signing.ChainID)
	return receipt
}

func TestRelaySimApps(t *testing.T) {
	coord := ibctesting.NewCoordinator(t, 2)
	a, b := coord.GetChain(ibctesting.GetChainID(1)), coord.GetChain(ibctesting.GetChainID(2))
	path := ibctesting.NewTransferPath(a, b)
	coord.Setup(path)
	spool := t.TempDir()
	listen(t, spool, a, 1)
	listen(t, spool, b, 2)
	amount := sdk.NewInt64Coin(sdk.DefaultBondDenom, 1700)
	from, to := a.SenderAccount.GetAddress(), b.SenderAccount.GetAddress()
	balance := func() sdk.Coin {
		return a.GetSimApp().BankKeeper.GetBalance(a.GetContext(), from, sdk.DefaultBondDenom)
	}
	send := func(deadline uint64) *abci.ExecTxResult {
		msg := transfer.NewMsgTransfer("transfer", path.EndpointA.ChannelID, amount, from.String(), to.String(),
			clienttypes.NewHeight(1, 110), deadline, "")
		result, err := a.SendMsgs(msg)
		require.NoError(t, err)
		return result
	}
	commitment := func(seq uint64) []byte {
		return a.App.GetIBCKeeper().ChannelKeeper.GetPacketCommitment(a.GetContext(), "transfer", path.EndpointA.ChannelID, seq)
	}
	before := balance()
	out := send(0)
	require.NotEmpty(t, commitment(1))
	require.NoError(t, path.EndpointB.UpdateClient())
	receipt := prepare(t, path, out, "recv", nil)
	ack, err := ibctesting.ParseAckFromEvents(receipt.Events)
	require.NoError(t, err)
	voucher := transfer.GetTransferCoin("transfer", path.EndpointB.ChannelID, sdk.DefaultBondDenom, amount.Amount)
	require.Equal(t, voucher, b.GetSimApp().BankKeeper.GetBalance(b.GetContext(), to, voucher.Denom))
	require.NoError(t, path.EndpointA.UpdateClient())
	prepare(t, path, out, "ack", ack)
	require.Empty(t, commitment(1))
	require.Equal(t, before.Sub(amount), balance())
	before = balance()
	expiring := send(uint64(coord.CurrentTime.Add(time.Minute).UnixNano()))
	require.NotEmpty(t, commitment(2))
	require.Equal(t, before.Sub(amount), balance())
	coord.IncrementTimeBy(2 * time.Minute)
	require.NoError(t, path.EndpointA.UpdateClient())
	prepare(t, path, expiring, "timeout", nil)
	require.Empty(t, commitment(2))
	require.Equal(t, before, balance())
	t.Log("verified voucher credit, acknowledgement and timeout refund")
	verifyIndexer(t, spool, path, from, to, balance(), voucher)
}
