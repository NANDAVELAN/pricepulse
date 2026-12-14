import React from "react";
import { createRoot } from "react-dom/client";
import "./styles/console.css";
import App from "./App";
import LoginGate from "./components/LoginGate";

createRoot(document.getElementById("root")).render(
  <React.StrictMode>
    <LoginGate>
      <App />
    </LoginGate>
  </React.StrictMode>
);
