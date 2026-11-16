import { useEffect, useState } from 'react';
import './index.css';

interface SystemEvent {
  id: string;
  timestamp: string;
  type: string;
  source: string;
  status: 'info' | 'success' | 'warning' | 'danger';
  message: string;
}

function App() {
  const [activeTab, setActiveTab] = useState<'dashboard' | 'policies' | 'audit'>('dashboard');
  const [events, setEvents] = useState<SystemEvent[]>([]);
  const [policies, setPolicies] = useState<any[]>([]);
  const [auditLogs, setAuditLogs] = useState<any[]>([]);
  const [stats, setStats] = useState({
    activePolicies: 1,
    eventsProcessed: 2,
    actionsFired: 1,
    health: 'Online'
  });

  useEffect(() => {
    setEvents([]);
    setStats(prev => ({ ...prev, activePolicies: 1, eventsProcessed: 0, actionsFired: 0 }));

    let ws: WebSocket;
    let reconnectTimer: NodeJS.Timeout;

    const connectWebSocket = () => {
      ws = new WebSocket('ws://localhost:8000/dashboard/ws/events');

      ws.onopen = () => {
        console.log('Connected to OrchestrECA Core Engine WebSocket');
        setStats(prev => ({ ...prev, health: 'Online' }));
      };

      ws.onmessage = (event) => {
        try {
          const payload = JSON.parse(event.data);
          
          const newEvent: SystemEvent = {
            id: Math.random().toString(36).substring(2, 9),
            timestamp: new Date().toISOString(),
            type: payload.type,
            source: payload.data?.source || 'Unknown',
            status: payload.data?.status || 'info',
            message: payload.data?.message || 'Unknown event'
          };

          setEvents(prev => [newEvent, ...prev].slice(0, 50));
          
          setStats(prev => ({
            ...prev,
            eventsProcessed: prev.eventsProcessed + 1,
            actionsFired: newEvent.type === 'PolicyTriggered' ? prev.actionsFired + 1 : prev.actionsFired
          }));
        } catch (err) {
          console.error("Failed to parse websocket message", err);
        }
      };

      ws.onclose = () => {
        console.log('WebSocket disconnected, attempting to reconnect...');
        setStats(prev => ({ ...prev, health: 'Offline' }));
        reconnectTimer = setTimeout(connectWebSocket, 3000);
      };
    };

    connectWebSocket();

    return () => {
      clearTimeout(reconnectTimer);
      if (ws) ws.close();
    };
  }, []);

  useEffect(() => {
    if (activeTab === 'policies') {
      fetch('http://localhost:8000/policies')
        .then(res => res.json())
        .then(data => setPolicies(data))
        .catch(console.error);
    } else if (activeTab === 'audit') {
      fetch('http://localhost:8000/audit')
        .then(res => res.json())
        .then(data => setAuditLogs(data))
        .catch(console.error);
    }
  }, [activeTab]);

  return (
    <div className="dashboard-container">
      <aside className="sidebar">
        <div className="logo">
          <span className="logo-icon">⚡</span> OrchestrECA
        </div>
        <nav className="nav-menu">
          <div className={`nav-item ${activeTab === 'dashboard' ? 'active' : ''}`} onClick={() => setActiveTab('dashboard')}>📊 Dashboard</div>
          <div className={`nav-item ${activeTab === 'policies' ? 'active' : ''}`} onClick={() => setActiveTab('policies')}>📜 Policies</div>
          <div className={`nav-item ${activeTab === 'audit' ? 'active' : ''}`} onClick={() => setActiveTab('audit')}>🔍 Audit Logs</div>
        </nav>
      </aside>
      
      <main className="main-content">
        <header className="header">
          <h1 className="page-title">Command Center</h1>
          <div className="status-badge">
            <div className="pulse"></div>
            Engine {stats.health}
          </div>
        </header>

        {activeTab === 'dashboard' && (
          <>
            <section className="metrics-grid">
              <div className="metric-card">
                <div className="metric-title">Active Policies</div>
                <div className="metric-value">{stats.activePolicies}</div>
              </div>
              <div className="metric-card">
                <div className="metric-title">Events Processed</div>
                <div className="metric-value">{stats.eventsProcessed.toLocaleString()}</div>
              </div>
              <div className="metric-card">
                <div className="metric-title">Actions Fired</div>
                <div className="metric-value">{stats.actionsFired.toLocaleString()}</div>
              </div>
              <div className="metric-card">
                <div className="metric-title">Avg Latency</div>
                <div className="metric-value">14ms</div>
              </div>
            </section>

            <section className="panels-grid">
              <div className="panel">
                <div className="panel-header">
                  Real-time Event Stream
                </div>
                <div className="event-list">
                  {events.map(ev => (
                    <div key={ev.id} className={`event-item ${ev.status}`}>
                      <div className="event-meta">
                        <span>{new Date(ev.timestamp).toLocaleTimeString()}</span>
                        <span>{ev.source}</span>
                      </div>
                      <div className="event-title">{ev.type}</div>
                      <div className="event-desc">{ev.message}</div>
                    </div>
                  ))}
                  {events.length === 0 && <div style={{ color: '#888', padding: '1rem' }}>Listening for incoming events...</div>}
                </div>
              </div>
              <div className="panel">
                <div className="panel-header">Most Triggered Policies</div>
                <div className="event-list" style={{ gap: '1.5rem' }}>
                  <div>
                    <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: '0.5rem' }}>
                      <span>Auto Climate</span>
                      <span style={{ color: 'var(--accent)' }}>45%</span>
                    </div>
                    <div style={{ width: '100%', height: '6px', background: 'rgba(255,255,255,0.1)', borderRadius: '3px' }}>
                      <div style={{ width: '45%', height: '100%', background: 'var(--accent)', borderRadius: '3px' }}></div>
                    </div>
                  </div>
                </div>
              </div>
            </section>
          </>
        )}

        {activeTab === 'policies' && (
          <section className="panel" style={{ marginTop: '1rem' }}>
            <div className="panel-header">Active Policies</div>
            <div className="event-list">
              {policies.map(p => (
                <div key={p.id} className="event-item info">
                  <div className="event-title">{p.name} {p.enabled ? '🟢' : '🔴'}</div>
                  <div className="event-desc">{p.description}</div>
                  <div className="event-meta" style={{ marginTop: '0.5rem' }}>
                    Type: {p.type} | Priority: {p.priority}
                  </div>
                </div>
              ))}
              {policies.length === 0 && <div style={{ color: '#888', padding: '1rem' }}>No policies found.</div>}
            </div>
          </section>
        )}

        {activeTab === 'audit' && (
          <section className="panel" style={{ marginTop: '1rem' }}>
            <div className="panel-header">Recent Audit Logs</div>
            <div className="event-list">
              {auditLogs.map(log => (
                <div key={log.id} className={`event-item ${log.status === 'success' ? 'success' : 'danger'}`}>
                  <div className="event-meta">
                    <span>{new Date(log.timestamp).toLocaleString()}</span>
                  </div>
                  <div className="event-title">Policy Executed: {log.policy_id}</div>
                  <div className="event-desc">Actions: {log.action_executed}</div>
                  <div className="event-desc">Status: {log.status}</div>
                </div>
              ))}
              {auditLogs.length === 0 && <div style={{ color: '#888', padding: '1rem' }}>No audit logs found.</div>}
            </div>
          </section>
        )}
      </main>
    </div>
  );
}

export default App;
