import { DocumentsView } from "../components/DocumentsView";
import { useAppData } from "../context/AppData";
import { PageHeader } from "../layout/PageHeader";

export function DocumentsPage() {
  const { catalogVersion, setDocCount } = useAppData();
  return (
    <div className="page">
      <PageHeader
        title="Documents"
        description="Upload or paste text. Each document is split into chunks, embedded, and stored on the shards the hash ring picks for its id."
      />
      <DocumentsView catalogVersion={catalogVersion} onCountChange={setDocCount} />
    </div>
  );
}
