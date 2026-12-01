import type { Config } from "tailwindcss";

const config: Config = {
  darkMode: "class",
  content: ["./src/**/*.{js,ts,jsx,tsx,mdx}"],
  theme: {
    extend: {
      colors: {
        obsidian: "#07090D",
        surface: "#0E1218",
        elevated: "#151B24",
        borderSubtle: "#1F2937",
        ocean: {
          400: "#38BDF8",
          500: "#0EA5E9",
          600: "#0284C7",
        },
      },
    },
  },
  plugins: [],
};

export default config;