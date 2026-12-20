import { useEffect, useState } from "react";
import { usePoll, type Cluster } from "./api";
import { ClusterPage } from "./pages/ClusterPage";
import { CommandsPage } from "./pages/CommandsPage";
import { ReplicationPage } from "./pages/ReplicationPage";
import { StoragePage } from "./pages/StoragePage";
import { ExperimentsPage } from "./pages/ExperimentsPage";
import { BenchmarksPage, ArchitecturePage } from "./pages/StaticPages";

const PAGES = ["cluster", "commands", "replication", "storage", "experiments", "benchmarks", "architecture"] as const;
type Page = (typeof PAGES)[number];

function currentPage(): Page {
  const h = window.location.hash.replace("#/", "") as Page;
  return PAGES.includes(h) ? h : "cluster";
}

export function App() {
  const [page, setPage] = useState<Page>(currentPage());
  useEffect(() => {
    const on = () => setPage(currentPage());
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  }, []);
  const cluster = usePoll<Cluster>("/api/v1/cluster", 1000);
  const leaders = cluster.data?.reportedLeaders ?? [];

  return (
    <div className="shell">
      <header className="top">
        <div className="brand">
          <span className="mark" aria-hidden="true">
            <i /><i /><i />
          </span>
          QuorumDB
        </div>
        <nav aria-label="Sections">
          {PAGES.map((p) => (
            <a key={p} href={`#/${p}`} aria-current={p === page ? "page" : undefined}>
              {p[0].toUpperCase() + p.slice(1)}
            </a>
          ))}
        </nav>
        <div className="status" role="status">
          {cluster.error ? (
            <span className="bad">{cluster.error}</span>
          ) : leaders.length === 0 ? (
            <span className="warn">no node reports LEADER</span>
          ) : (
            <span>
              reported leader{leaders.length > 1 ? "s" : ""}:{" "}
              {leaders.map((l) => `${l.id} (term ${l.term})`).join(", ")}
            </span>
          )}
        </div>
      </header>
      <main>
        {page === "cluster" && <ClusterPage cluster={cluster} />}
        {page === "commands" && <CommandsPage />}
        {page === "replication" && <ReplicationPage cluster={cluster.data} />}
        {page === "storage" && <StoragePage />}
        {page === "experiments" && <ExperimentsPage />}
        {page === "benchmarks" && <BenchmarksPage />}
        {page === "architecture" && <ArchitecturePage />}
      </main>
    </div>
  );
}
