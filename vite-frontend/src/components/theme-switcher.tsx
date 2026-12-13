import type { ThemeMode } from "@/components/theme-provider";

import { Button } from "@heroui/button";
import {
  Dropdown,
  DropdownItem,
  DropdownMenu,
  DropdownTrigger,
} from "@heroui/dropdown";

import { MoonFilledIcon, SunFilledIcon } from "@/components/icons";
import { useThemeMode } from "@/components/theme-provider";

const labels = {
  light: "浅色模式",
  dark: "深色模式",
  system: "跟随系统",
};

function ThemeIcon({ mode }: { mode: ThemeMode }) {
  if (mode === "light") {
    return (
      <SunFilledIcon className="text-amber-600 dark:text-amber-300" size={18} />
    );
  }
  if (mode === "dark") {
    return (
      <MoonFilledIcon className="text-blue-600 dark:text-sky-300" size={18} />
    );
  }

  return (
    <svg
      aria-hidden="true"
      className="size-[18px] text-default-600"
      fill="none"
      stroke="currentColor"
      strokeLinecap="round"
      strokeWidth="1.8"
      viewBox="0 0 24 24"
    >
      <rect height="14" rx="2.5" width="20" x="2" y="3" />
      <path d="M12 17v4m-4 0h8" />
    </svg>
  );
}

export function ThemeSwitcher() {
  const { mode, setMode } = useThemeMode();

  return (
    <Dropdown placement="bottom-end">
      <DropdownTrigger>
        <Button
          aria-label={`选择配色，当前为${labels[mode]}`}
          className="h-10 min-w-0 shrink-0 gap-2 rounded-full border border-default-200 bg-content1 px-3 text-sm font-medium text-foreground shadow-sm"
          type="button"
          variant="light"
        >
          <ThemeIcon mode={mode} />
          <span className="hidden min-[360px]:inline">{labels[mode]}</span>
          <svg
            aria-hidden="true"
            className="size-4 text-default-500"
            fill="none"
            viewBox="0 0 16 16"
          >
            <path
              d="m4 6 4 4 4-4"
              stroke="currentColor"
              strokeLinecap="round"
              strokeLinejoin="round"
              strokeWidth="1.6"
            />
          </svg>
        </Button>
      </DropdownTrigger>
      <DropdownMenu
        disallowEmptySelection
        aria-label="选择配色"
        selectedKeys={[mode]}
        selectionMode="single"
      >
        {(Object.keys(labels) as ThemeMode[]).map((key) => (
          <DropdownItem
            key={key}
            className="min-h-10 gap-3 px-3 data-[selected=true]:bg-default-100"
            startContent={<ThemeIcon mode={key} />}
            onPress={() => setMode(key)}
          >
            {labels[key]}
          </DropdownItem>
        ))}
      </DropdownMenu>
    </Dropdown>
  );
}
