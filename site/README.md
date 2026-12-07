# Documentos e Templates — site

Aplicação Angular 22 com geração estática (SSG) para listar e disponibilizar os arquivos da
pasta `docs/`.

## Desenvolvimento

```bash
cd site
npm install
npm start
```

A interface fica disponível em `http://localhost:4200/`. Os botões de download apontam para
`docs/...`, que são servidos pelo GitHub Pages após o build.

## Build

```bash
cd site
npm run build
```

O build usa `outputMode: "static"` com pré-renderização da rota `/` e grava o resultado
diretamente na raiz do repositório:

- `index.html` (página pré-renderizada)
- `main.js` e `styles.css`
- `favicon.svg`
- `prerendered-routes.json`

Os arquivos originais de `docs/` não são alterados. O `.nojekyll` da raiz é mantido para o
GitHub Pages publicar o conteúdo sem processamento do Jekyll.

## Adicionar um arquivo à listagem

Inclua o novo documento em `src/app/models/document-file.model.ts` e rode o build novamente.
O caminho de download é montado automaticamente como `docs/<nome-do-arquivo>`.

## Testes

```bash
cd site
npm test -- --watch=false
```
