/** Measured results, copied from the README's "Does it work?" tables (evaluation/results/). */
export function QualityTable() {
  const rows: [string, string, string, string, string][] = [
    ["Vector (MiniLM-L6)", "fixed 500/50", "0.815", "0.675", "11 ms"],
    ["Hybrid (vector + BM25)", "sentence-aware", "0.830", "0.694", "28 ms"],
    ["Vector + cross-encoder re-rank", "fixed", "0.836", "0.713", "845 ms"],
    ["Hybrid, HNSW index", "sentence-aware", "0.830", "0.693", "19 ms"],
  ];
  return (
    <div className="table-wrap">
      <table className="data-table results-table">
        <caption>Retrieval quality on BEIR SciFact (5,183 documents, 300 queries)</caption>
        <thead>
          <tr>
            <th scope="col">Retrieval</th>
            <th scope="col">Chunking</th>
            <th scope="col" className="num">Recall@10</th>
            <th scope="col" className="num">nDCG@10</th>
            <th scope="col" className="num">p50</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r[0]}>
              <th scope="row">{r[0]}</th>
              <td>{r[1]}</td>
              <td className="num">{r[2]}</td>
              <td className="num">{r[3]}</td>
              <td className="num">{r[4]}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function FaultTable() {
  const rows: [string, string][] = [
    ["Kill 1 of 3 shard processes during a 55-query burst", "55 of 55 answered from replicas; repair restores exact ring placement on restart"],
    ["Kill a shard right after an acknowledged write, before any snapshot", "The document is there after restart (write-ahead log replay)"],
    ["Slow one shard by 1 s", "Search stays under 500 ms and every document is still found"],
  ];
  return (
    <div className="table-wrap">
      <table className="data-table results-table">
        <caption>Fault tolerance, from the chaos test</caption>
        <thead>
          <tr>
            <th scope="col">Scenario</th>
            <th scope="col">Result</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r[0]}>
              <th scope="row">{r[0]}</th>
              <td>{r[1]}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
