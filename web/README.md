# Oil Flow Map: website

Next.js site for the project; see the [main README](../README.md).

```bash
npm ci
npm run dev           # localhost:3000
npm run export-data   # refresh public/data from Neo4j (needs NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD)
```

The site has no server code: every page reads the static JSON in `public/data`, written by `scripts/export-data.mts`.
