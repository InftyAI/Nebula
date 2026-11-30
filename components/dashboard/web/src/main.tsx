import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { LiveProvider } from "./api";
import { App } from "./App";
import { ThemeProvider } from "./theme";
import "@fontsource-variable/inter";
import "./styles.css";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <BrowserRouter>
      <ThemeProvider>
        <LiveProvider>
          <App />
        </LiveProvider>
      </ThemeProvider>
    </BrowserRouter>
  </StrictMode>,
);
