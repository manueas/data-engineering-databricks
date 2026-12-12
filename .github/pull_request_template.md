## Descrição
Descreva de forma objetiva o que foi alterado e qual Épico/Task (`E0X / TX.Y`) este PR resolve.

## Tipo de Mudança
- [ ] `feat`: Nova funcionalidade
- [ ] `fix`: Correção de bug
- [ ] `refactor`: Refatoração sem mudança de comportamento
- [ ] `docs`: Documentação (`README.md`, `docs/*.md`)
- [ ] `ci`: CI/CD, segurança ou governança de repositório
- [ ] `test`: Adição ou ajuste de testes

## Checklist DataOps & Segurança
- [ ] Nenhum segredo, token, chave ou `.env` foi incluído no diff (`gitleaks` limpo)
- [ ] Nenhum arquivo pesado (`input/`, `data/`, `*.parquet`, arquivos > 1 MB) foi versionado
- [ ] `ruff check` e `ruff format --check` passando localmente
- [ ] `pytest` passando com cobertura >= 80% em `src/` (quando aplicável)
- [ ] Documentação viva atualizada (`docs/PLANO_EXECUCAO_EPICOS_TASKS.md`, `docs/DECISIONS.md` ou `docs/LESSONS_LEARNED.md`), se houve mudança de decisão ou descoberta de API
