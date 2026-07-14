package hub

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/morcux/run-hub/proto"
)

type Connection struct {
	clientID    string
	stream      pb.HubService_ConnectServer
	sendMu      sync.Mutex
	connectedAt time.Time
	lastSeen    atomic.Int64
}

func NewConnection(clientID string, stream pb.HubService_ConnectServer) *Connection {
	c := &Connection{
		clientID:    clientID,
		stream:      stream,
		connectedAt: time.Now(),
	}
	c.Touch()
	return c
}

func (c *Connection) SendTask(requestID, action, payload string, timeoutSeconds int64) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.stream.Send(&pb.ServerMessage{
		RequestId:      requestID,
		Action:         action,
		Payload:        payload,
		TimeoutSeconds: timeoutSeconds,
	})
}

func (c *Connection) Touch() {
	c.lastSeen.Store(time.Now().UnixNano())
}

func (c *Connection) LastSeen() time.Time {
	return time.Unix(0, c.lastSeen.Load())
}

type WorkerInfo struct {
	ClientID     string    `json:"clientId"`
	ConnectedAt  time.Time `json:"connectedAt"`
	LastSeen     time.Time `json:"lastSeen"`
	RunningTasks int       `json:"runningTasks"`
}

type Registry struct {
	mu          sync.RWMutex
	connections map[string]*Connection
}

func NewRegistry() *Registry {
	return &Registry{connections: make(map[string]*Connection)}
}

func (r *Registry) Register(conn *Connection) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.connections[conn.clientID]; exists {
		return fmt.Errorf("client %q is already connected", conn.clientID)
	}
	r.connections[conn.clientID] = conn
	return nil
}

func (r *Registry) Unregister(clientID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.connections, clientID)
}

func (r *Registry) GetConnection(clientID string) (*Connection, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	conn, ok := r.connections[clientID]
	return conn, ok
}

func (r *Registry) List() []WorkerInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]WorkerInfo, 0, len(r.connections))
	for _, c := range r.connections {
		out = append(out, WorkerInfo{
			ClientID:    c.clientID,
			ConnectedAt: c.connectedAt,
			LastSeen:    c.LastSeen(),
		})
	}
	return out
}
