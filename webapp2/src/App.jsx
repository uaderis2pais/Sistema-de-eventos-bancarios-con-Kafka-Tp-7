import React, { useEffect, useState } from "react";
import "./App.css";

function App() {
  const [events, setEvents] = useState([]);
  const [connected, setConnected] = useState(false);
  const [formData, setFormData] = useState({
    fromAccount: "",
    toAccount: "",
    amount: "",
    currency: "ARS",
    userId: "u123",
  });

  useEffect(() => {
    const ws = new WebSocket("ws://localhost:4000");

    ws.onopen = () => {
      setConnected(true);
      ws.send(JSON.stringify({ userId: formData.userId }));
    };

    ws.onmessage = (msg) => {
      const event = JSON.parse(msg.data);
      console.log("Evento recibido:", event);
      setEvents((prev) => [...prev, event]);
    };

    ws.onclose = () => setConnected(false);

    return () => ws.close();
  }, [formData.userId]);

  const handleChange = (e) => {
    const { name, value } = e.target;
    setFormData({ ...formData, [name]: value });
  };

  const handleSubmit = async (e) => {
    e.preventDefault();
    setEvents([]);

    try {
      const res = await fetch("http://localhost:3000/transactions", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(formData),
      });

      const data = await res.json();
      console.log("Transacción enviada:", data);
    } catch (err) {
      console.error("Error al enviar:", err);
    }
  };

  return (
    <div className="container">
      <div className="left">
        <h2>Iniciar Transacción</h2>
        <p className="status">
          Estado del WebSocket: {connected ? "Conectado" : "Desconectado"}
        </p>
        <form onSubmit={handleSubmit} className="form">
          <label>Cuenta origen:</label>
          <input
            name="fromAccount"
            value={formData.fromAccount}
            onChange={handleChange}
            required
          />

          <label>Cuenta destino:</label>
          <input
            name="toAccount"
            value={formData.toAccount}
            onChange={handleChange}
            required
          />

          <label>Monto:</label>
          <input
            type="number"
            name="amount"
            value={formData.amount}
            onChange={handleChange}
            required
          />

          <label>Moneda:</label>
          <select
            name="currency"
            value={formData.currency}
            onChange={handleChange}
          >
            <option value="ARS">ARS</option>
            <option value="USD">USD</option>
          </select>

          <label>User ID:</label>
          <input
            name="userId"
            value={formData.userId}
            onChange={handleChange}
            required
          />

          <button type="submit">Enviar</button>
        </form>
      </div>

      <div className="right">
        <h2>Eventos</h2>
        {events.length === 0 ? (
          <p className="empty-msg">Aún no hay transacciones.</p>
        ) : (
          <div className="timeline">
            {events.map((ev, i) => {
              const pl = ev.payload || {};
              const amount = pl.amount ?? pl.value ?? null;
              const currency = pl.currency ?? "";
              const risk = pl.risk ?? null;
              const channels = pl.channels ?? null;
              const ts = Number(ev.ts);

              return (
                <div key={i} className="event-card">
                  <b>{ev.type}</b>
                  <div>ID: {ev.transactionId}</div>
                  {risk && <div>Riesgo: {risk}</div>}
                  {amount && (
                    <div>
                      Monto: {amount} {currency}
                    </div>
                  )}
                  {channels && (
                    <div>Notificado por: {channels.join(", ")}</div>
                  )}
                  <div style={{ fontSize: "0.8em", color: "#888" }}>
                    {ts ? new Date(ts).toLocaleString() : "Sin timestamp"}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}

export default App;
