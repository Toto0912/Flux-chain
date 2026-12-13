import type { ReactNode } from "react";

import {
  createContext,
  useContext,
  useEffect,
  useLayoutEffect,
  useState,
} from "react";

export type ThemeMode = "light" | "dark" | "system";

// 旧版 heroui-theme 保存的是当时的系统颜色，不能视为用户主动选择。
const storageKey = "fluxchain-theme";
const ThemeContext = createContext<{
  mode: ThemeMode;
  setMode: (mode: ThemeMode) => void;
} | null>(null);

function readMode(): ThemeMode {
  try {
    const value = localStorage.getItem(storageKey);

    return value === "light" || value === "dark" ? value : "system";
  } catch {
    return "system";
  }
}

export function ThemeProvider({ children }: { children: ReactNode }) {
  const [mode, setCurrentMode] = useState(readMode);

  useLayoutEffect(() => {
    const media =
      mode === "system"
        ? window.matchMedia?.("(prefers-color-scheme: dark)")
        : undefined;
    const apply = () => {
      const dark = mode === "dark" || !!media?.matches;
      const root = document.documentElement;

      root.classList.toggle("dark", dark);
      root.classList.toggle("light", !dark);
    };

    apply();
    if (!media) return;

    if (media.addEventListener) {
      media.addEventListener("change", apply);

      return () => media.removeEventListener("change", apply);
    }

    // 兼容仅支持 addListener 的旧版 WebView。
    media.addListener(apply);

    return () => media.removeListener(apply);
  }, [mode]);

  useEffect(() => {
    const syncTabs = (event: StorageEvent) => {
      if (event.key === storageKey || event.key === null) {
        setCurrentMode(readMode());
      }
    };

    window.addEventListener("storage", syncTabs);

    return () => window.removeEventListener("storage", syncTabs);
  }, []);

  function setMode(next: ThemeMode) {
    setCurrentMode(next);
    try {
      localStorage.setItem(storageKey, next);
    } catch {
      // 存储不可写时，本页仍可切换配色。
    }
  }

  return (
    <ThemeContext.Provider value={{ mode, setMode }}>
      {children}
    </ThemeContext.Provider>
  );
}

export function useThemeMode() {
  const value = useContext(ThemeContext);

  if (!value) throw new Error("useThemeMode requires ThemeProvider");

  return value;
}
