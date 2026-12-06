import { ChatView } from "../components/ChatView";
import { useAppData } from "../context/AppData";

export function AskPage() {
  const { docCount } = useAppData();
  return (
    <div className="page page-ask">
      <ChatView hasDocuments={docCount === null ? null : docCount > 0} />
    </div>
  );
}
