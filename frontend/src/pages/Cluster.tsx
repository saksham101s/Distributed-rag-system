import { ClusterView } from "../components/ClusterView";
import { useAppData } from "../context/AppData";
import { PageHeader } from "../layout/PageHeader";

export function ClusterPage() {
  const { status, events } = useAppData();
  return (
    <div className="page">
      <PageHeader
        title="Cluster"
        description="Shard health, ring placement and replica repair. With failure controls on, you can take a shard down and watch the cluster recover."
      />
      <ClusterView status={status} events={events} />
    </div>
  );
}
