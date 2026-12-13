import {heroui} from "@heroui/theme"

/** @type {import('tailwindcss').Config} */
export default {
  content: [
    "./index.html",
    './src/layouts/**/*.{js,ts,jsx,tsx,mdx}',
    './src/pages/**/*.{js,ts,jsx,tsx,mdx}',
    './src/components/**/*.{js,ts,jsx,tsx,mdx}',
    "./node_modules/@heroui/theme/dist/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {},
  },
  darkMode: "class",
  plugins: [
    heroui({
      themes: {
        light: {
          colors: {
            background: "#fbf7ef",
            foreground: { DEFAULT: "#302e2a" },
            content1: { DEFAULT: "#fffdf8", foreground: "#302e2a" },
            content2: { DEFAULT: "#f5f0e7", foreground: "#403c36" },
            content3: { DEFAULT: "#e8e1d5", foreground: "#514c44" },
            content4: { DEFAULT: "#d7cdbd", foreground: "#635e56" },
            divider: "#e8e1d5",
            primary: { DEFAULT: "#1264bf", foreground: "#ffffff" },
            default: {
              50: "#faf7f1", 100: "#f5f0e7", 200: "#e8e1d5", 300: "#d7cdbd",
              400: "#918879", 500: "#736b60", 600: "#60594f", 700: "#514c44",
              800: "#403c36", 900: "#302e2a", DEFAULT: "#e8e1d5", foreground: "#302e2a",
            },
          },
        },
        dark: {
          colors: {
            background: "#071b30",
            foreground: { DEFAULT: "#ecf5ff" },
            content1: { DEFAULT: "#102a43", foreground: "#ecf5ff" },
            content2: { DEFAULT: "#193752", foreground: "#dbeafa" },
            content3: { DEFAULT: "#284965", foreground: "#c7dbef" },
            content4: { DEFAULT: "#385d7d", foreground: "#e1efff" },
            divider: "#284965",
            primary: { DEFAULT: "#73c6ff", foreground: "#071b30" },
            default: {
              50: "#0c233b", 100: "#193752", 200: "#284965", 300: "#385d7d",
              400: "#849fb8", 500: "#a0bbd3", 600: "#bad1e7", 700: "#c7dbef",
              800: "#dbeafa", 900: "#ecf5ff", DEFAULT: "#284965", foreground: "#ecf5ff",
            },
          },
        },
      },
    }),
  ],
}
