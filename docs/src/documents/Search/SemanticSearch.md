---
name: Semantic Search
route: /SemanticSearch
menu: Documentation
submenu: Search
---

import  themen  from 'theme/styles/styled-colors';
import  * as theme  from 'react-syntax-highlighter/dist/esm/styles/hljs';
import SyntaxHighlighter from 'react-syntax-highlighter';

# Semantic Search

Semantic search finds entities by **meaning** rather than by exact keywords: a search for "customer revenue" also
can find a table named `sales_by_client`. Each entity's name, description, classifications, labels and assigned glossary
terms are turned into a vector (an embedding) by a machine-learning model running in OpenSearch, and searches return
the entities whose vectors are closest to the query's.

It needs the OpenSearch index backend, and it is off by default.

#### Components

* **Atlas server**: the search REST endpoints and the UI.
* **Semantic Indexer**: a separate service that consumes Atlas entity notifications from Kafka and stores the embedding of each created or updated entity in the OpenSearch vertex index.
* **Semantic repair tool**: computes embeddings for existing entities, e.g. at the first rollout or after an index rebuild.

The indexer, the repair tool and the setup scripts ship in their own package, `apache-atlas-<version>-semantic-indexer.tar.gz`.

#### Enabling

1. OpenSearch 2.4+ with the k-NN, ML Commons and Neural Search plugins, and a deployed embedding model (`bin/init-opensearch-semantic-local.sh` deploys one). Without nodes that have the `ml` role, the script sets `plugins.ml_commons.only_run_on_ml_node=false`, so the model runs on the data nodes; production clusters should use dedicated ML nodes.
2. The vertex index must be created with k-NN enabled: set `atlas.graph.index.search.opensearch.create.ext.knn=true` before Atlas first starts (existing installations: `bin/atlas_vertex_index_enable_knn.sh`).
3. In `atlas-application.properties`, shared by Atlas, the indexer and the repair tool:

<SyntaxHighlighter wrapLines={true} language="properties" style={theme.dark}>
{`atlas.semantic.enabled=true
atlas.semantic.model.name=huggingface/sentence-transformers/paraphrase-MiniLM-L3-v2
atlas.semantic.embedding.dimension=384`}
</SyntaxHighlighter>

4. Restart Atlas, start the Semantic Indexer (`bin/atlas_semantic_indexer.sh`), then run `bin/atlas_semantic_repair.sh` once for existing entities.

#### What is embedded

Only the entity attributes listed in `atlas.semantic.text.attributes` are embedded, plus classifications, labels,
custom attributes and assigned glossary terms. Attributes are matched by name on every type, built-in or custom, so
`comment` covers both `hive_table.comment` and `hive_column.comment`; a type-qualified name (`hive_table.comment`) or
an internal property (`__guid`) is rejected at startup. Other attributes, for example a custom type's
`summary` or `notes`, are not embedded until their name is added to the list. Business metadata attributes are
matched by name too: with `domain` in the list, the `domain` attribute of any business metadata is embedded. Small embedding models only read the
beginning of the text, so list the most meaningful attributes first. After changing the list, run
`bin/atlas_semantic_repair.sh --all` to re-embed existing entities.

<SyntaxHighlighter wrapLines={true} language="properties" style={theme.dark}>
{`# default
atlas.semantic.text.attributes=name,displayName,description,userDescription,comment,qualifiedName`}
</SyntaxHighlighter>

#### Using it

In the UI, choose the **Semantic** search scope, or open the **Similar (Semantic)** tab of an entity.

Search by text:

<SyntaxHighlighter wrapLines={true} language="json" style={theme.dark}>
{`POST /api/atlas/v2/search/semantic
{"query": "customer revenue table", "topK": 10, "typeName": "hive_table"}`}
</SyntaxHighlighter>

Find entities similar to a given one (identified by type and unique attributes, as in entity GET):

<SyntaxHighlighter wrapLines={true} language="powershell" style={theme.dark}>
{`GET /api/atlas/v2/search/semantic/similar/uniqueAttribute/type/hive_table?attr:qualifiedName=<qualifiedName>&topK=10`}
</SyntaxHighlighter>

Results are in `fullTextResult`, best first, each with its entity header and `score`. Both endpoints accept `topK`,
`minScore`, `typeName`, `includeSubTypes`, `excludeDeletedEntities` and `attributes`; text search also accepts
`entityFilters`, as in basic search. Entities the user can't read are masked as in other searches. With semantic
search disabled the endpoints return 400; when OpenSearch isn't ready or is overloaded they return 503.

#### More

Architecture, all configuration properties, operations (index migration, model changes, reindexing, repair options)
and a local Docker setup are in the
[Semantic Search guide](https://github.com/apache/atlas/blob/master/dev-support/atlas-docker/SemanticSearch.md).
