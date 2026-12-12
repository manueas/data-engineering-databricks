# Lições Aprendidas (`LESSONS_LEARNED`)

Registro contínuo de descobertas técnicas, particularidades de APIs reais, comportamento do Databricks Free Edition Serverless, ajustes de rota e resoluções de problemas ao longo da execução do projeto.

> **Como registrar:** adicionar entradas curtas e objetivas sempre que houver mudança de decisão, descoberta de payload ou erro relevante resolvido durante um Épico.

---

## Modelo de Entrada

```markdown
### [YYYY-MM-DD] — Épico E0X: Título curto da lição
- **Contexto / O que aconteceu:** ...
- **Causa raiz:** ...
- **Solução aplicada & Impacto nos docs:** ... (listar docs atualizados, ex.: `DECISIONS.md`, `PLANO_IMPLEMENTACAO.md`)
```

---

## Registros Iniciais (Pré-Implementação — Herdados do Projeto Base)

### [2026-12-11] — Planejamento (Pré-E01): Contratos reais da CGU e IBGE
- **Contexto / O que aconteceu:** Na auditoria de `gov-br-convenios-pipeline`, foram identificados 3 comportamentos não triviais já mapeados para reaproveitamento: (1) inversão de `uf.sigla` ↔ `uf.nome` em `municipioConvenente` na CGU; (2) filtro de datas da CGU operando sobre `dataReferencia` e limitado a janelas de 1 mês; (3) IPCA (SIDRA 7060) cobrindo apenas 16 localidades + Brasil, exigindo fallback transparente para 11 UFs.
- **Causa raiz:** Peculiaridades dos contratos públicos das APIs da CGU e IBGE.
- **Solução aplicada & Impacto nos docs:** Regras defensivas preservadas no desenho de `01_convenios.sql` e `04_dim_macro_mensal.sql`, registradas em `docs/DECISIONS.md` (ADRs 008 e 009).

### [2026-12-11] — Planejamento (Pré-E01): Compatibilidade Delta Lake & Databricks Free Edition Serverless
- **Contexto / O que aconteceu:** Em Serverless/Unity Catalog, `input_file_name()` é depreciado, `CLUSTER BY` (Liquid Clustering) é mutuamente exclusivo com `PARTITION BY` e `ZORDER BY`, e a criação de novos catálogos sem External Location é restrita no Free Edition.
- **Causa raiz:** Restrições e evoluções nativas da arquitetura Serverless + Unity Catalog.
- **Solução aplicada & Impacto nos docs:** Padronizado uso de `_metadata.file_path`, Liquid Clustering (`CLUSTER BY`), catálogo padrão `workspace` com 5 schemas dedicados e `dbutils.secrets.get` exclusivo para credenciais em `docs/PLANO_IMPLEMENTACAO.md`, `docs/DATA_SYSTEM_DESIGN.md` e `docs/DECISIONS.md`.
