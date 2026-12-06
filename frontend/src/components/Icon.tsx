// One place that maps the UI's icon vocabulary to lucide icons, so call sites name what they mean.
import {
  Activity, ArrowDownToLine, ArrowLeft, ArrowRight, ArrowUpFromLine, BookOpen, Check, ChevronRight, CircleAlert,
  CircleDot, Copy, Eye, FileText, FolderGit2, Gauge, KeyRound, LayoutDashboard, LogOut, Menu, MessageSquareText, Moon,
  Network, Pause, Play, Plus, RotateCcw, Search, Send, Settings, Sparkles, Square, Sun, SunMoon, Trash2, Upload,
  Wrench, X, Zap, Eraser, Monitor, Layers, LucideIcon,
} from "lucide-react";

const ICONS = {
  overview: LayoutDashboard,
  docs: FileText,
  chat: MessageSquareText,
  cluster: Network,
  demo: Play,
  architecture: Layers,
  activity: Activity,
  settings: Settings,
  back: ArrowLeft,
  next: ArrowRight,
  chevron: ChevronRight,
  trash: Trash2,
  plus: Plus,
  close: X,
  bolt: Zap,
  up: ArrowUpFromLine,
  down: ArrowDownToLine,
  repair: Wrench,
  wipe: Eraser,
  upload: Upload,
  stop: Square,
  send: Send,
  play: Play,
  pause: Pause,
  logout: LogOut,
  key: KeyRound,
  eye: Eye,
  menu: Menu,
  search: Search,
  check: Check,
  alert: CircleAlert,
  dot: CircleDot,
  copy: Copy,
  reset: RotateCcw,
  sun: Sun,
  moon: Moon,
  system: Monitor,
  theme: SunMoon,
  gauge: Gauge,
  repo: FolderGit2,
  book: BookOpen,
  spark: Sparkles,
} satisfies Record<string, LucideIcon>;

export type IconName = keyof typeof ICONS;

export function Icon({ name, size = 16, className }: { name: IconName; size?: number; className?: string }) {
  const Glyph = ICONS[name];
  return <Glyph size={size} strokeWidth={1.75} aria-hidden className={className ? `icon ${className}` : "icon"} />;
}
