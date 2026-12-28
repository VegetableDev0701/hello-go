package client

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
)

// Member is a cluster node.
type Member = api.Member

// Status is a node's self-report.
type Status = api.Status

// Members lists the cluster membership and the current leader's id.
func (c *Client) Members(ctx context.Context) ([]Member, uint64, error) {
	resp, err := c.do(ctx, request{method: http.MethodGet, path: "/v1/members"})
	if err != nil {
		return nil, 0, err
	}
	var out api.MemberList
	if err := decode(resp, &out); err != nil {
		return nil, 0, err
	}
	return out.Members, out.Leader, nil
}

// AddMember adds a node to the cluster. The new node must already be running
// and configured with the cluster's peers.
func (c *Client) AddMember(ctx context.Context, m Member) ([]Member, error) {
	rq, err := c.jsonRequest(http.MethodPost, "/v1/members", api.AddMemberRequest{ID: m.ID, RaftAddr: m.RaftAddr, ClientAddr: m.ClientAddr})
	if err != nil {
		return nil, err
	}
	resp, err := c.do(ctx, rq)
	if err != nil {
		return nil, err
	}
	var out api.MemberList
	if err := decode(resp, &out); err != nil {
		return nil, err
	}
	return out.Members, nil
}

// RemoveMember removes a node from the cluster.
func (c *Client) RemoveMember(ctx context.Context, id uint64) ([]Member, error) {
	resp, err := c.do(ctx, request{method: http.MethodDelete, path: "/v1/members/" + strconv.FormatUint(id, 10)})
	if err != nil {
		return nil, err
	}
	var out api.MemberList
	if err := decode(resp, &out); err != nil {
		return nil, err
	}
	return out.Members, nil
}

// TransferLeader asks the leader to hand leadership to node id.
func (c *Client) TransferLeader(ctx context.Context, id uint64) error {
	rq, err := c.jsonRequest(http.MethodPost, "/v1/transfer-leader", api.TransferRequest{To: id})
	if err != nil {
		return err
	}
	resp, err := c.do(ctx, rq)
	if err != nil {
		return err
	}
	return decode(resp, nil)
}

// Status asks one specific node (not necessarily the leader) for its status.
func (c *Client) Status(ctx context.Context, endpoint string) (*Status, error) {
	one, err := New(Config{Endpoints: []string{endpoint}, Token: c.cfg.Token, HTTPClient: c.hc, MaxAttempts: 2, RequestTimeout: c.cfg.RequestTimeout})
	if err != nil {
		return nil, err
	}
	resp, err := one.do(ctx, request{method: http.MethodGet, path: "/v1/status"})
	if err != nil {
		return nil, err
	}
	var out api.Status
	if err := decode(resp, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CompactResult is the outcome of compacting one node.
type CompactResult = api.CompactResponse

// Compact asks one specific node to compact its local storage.
func (c *Client) Compact(ctx context.Context, endpoint string) (*CompactResult, error) {
	one, err := New(Config{Endpoints: []string{endpoint}, Token: c.cfg.Token, HTTPClient: c.hc, MaxAttempts: 2, RequestTimeout: 5 * time.Minute})
	if err != nil {
		return nil, err
	}
	resp, err := one.do(ctx, request{method: http.MethodPost, path: "/v1/admin/compact"})
	if err != nil {
		return nil, err
	}
	var out api.CompactResponse
	if err := decode(resp, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
