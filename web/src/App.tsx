const nodes = ['n1', 'n2', 'n3', 'n4', 'n5']

export default function App() {
  return (
    <main className="mx-auto flex min-h-full max-w-5xl flex-col gap-8 px-6 py-12">
      <header>
        <h1 className="text-3xl font-semibold tracking-tight text-slate-50">RaftScope</h1>
        <p className="mt-2 text-slate-400">
          A Raft key-value database with a live visual chaos lab. The dashboard arrives in Phase 8.
        </p>
      </header>
      <section aria-label="Cluster placeholder" className="flex flex-wrap gap-4">
        {nodes.map((id) => (
          <div
            key={id}
            className="flex h-20 w-20 items-center justify-center rounded-full border-2 border-slate-600 bg-slate-800 font-mono text-slate-300"
          >
            {id}
          </div>
        ))}
      </section>
    </main>
  )
}
