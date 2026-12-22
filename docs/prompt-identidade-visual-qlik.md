# Prompt: manter a identidade visual do painel Qlik no dashboard AI/BI

O passo 09 recria a estrutura e os números de cada pasta, com o tema padrão do acelerador. Este prompt serve para uma segunda etapa, opcional: aproximar cores, fontes, formatos e títulos do painel original. Use com o Genie Code ou outro assistente que aceite arquivos.

A IA só altera a apresentação. Datasets, consultas, campos e tipos de widget já foram validados contra as metric views e não podem mudar. O verificador do fim desta página recusa um JSON que mexa nisso.

## O que separar antes

| Material | Como obter | Obrigatório |
|---|---|---|
| `<app>.lvdash.json` gerado pelo passo 09 | Aba **9 · Dashboards → Baixar os .lvdash.json**, ou o volume `saida/dashboards/` | Sim |
| Tema do app Qlik (`theme.json`) | Qlik Cloud: console de gerenciamento → Temas → baixar. Qlik Sense Enterprise: pasta da extensão do tema. O tema em uso no app aparece em `GetAppProperties` (campo `theme`). Os temas nativos (`sense`, `breeze`, `horizon`, `card`) não precisam de arquivo: basta dizer qual é. | Sim |
| Cores dos objetos | Na mesma exportação do `_pastas.json`, o trecho `color` de `GetProperties` de cada objeto (`mode`, `paletteColor`, `byDimDef`, `measureScheme`, `conditionalColors`) | Recomendado |
| Cores fixas de dimensões e medidas mestras | `GetProperties` dos itens mestres: `coloring.colorMapRef` e o objeto de color map; `coloring.baseColor` nas medidas | Recomendado |
| Formato numérico das medidas | `qNumFormat` de cada medida (`qType`, `qFmt`, `qDec`, `qThou`) | Recomendado |
| Prints das pastas | Captura de cada pasta no Qlik, sem dados sensíveis | Opcional, ajuda na conferência |

Não envie dados de negócio. Prints com números reais de cliente não devem sair do ambiente do cliente.

## Prompt

Copie o bloco abaixo e anexe os arquivos.

````text
Você vai ajustar a APARÊNCIA de um dashboard Databricks AI/BI (formato .lvdash.json) para que ele fique o mais próximo possível do painel Qlik de origem. O dashboard já foi gerado e validado por um processo determinístico: estrutura, consultas e números estão corretos. Seu trabalho é só visual.

ARQUIVOS ANEXADOS
1. <app>.lvdash.json: o dashboard AI/BI gerado (fonte da verdade da estrutura).
2. theme.json do Qlik, ou o nome do tema nativo usado no app.
3. (opcional) propriedades de cor dos objetos, color maps dos itens mestres e qNumFormat das medidas.
4. (opcional) prints das pastas no Qlik.

O QUE VOCÊ NÃO PODE ALTERAR (o resultado será recusado se mudar)
- O array "datasets" inteiro.
- Em cada widget: "name", "queries" (datasetName, fields, disaggregated) e spec.widgetType.
- Os valores de "fieldName" e "queryName" nas encodings, e quais campos cada widget usa.
- A quantidade de páginas e de widgets, e o "name" de cada página.
- Não crie widgets, não remova widgets, não troque tipo de gráfico e não escreva SQL.

O QUE VOCÊ PODE ALTERAR
- uiSettings.theme: canvasBackgroundColor, widgetBackgroundColor, widgetBorderColor, fontColor, selectionColor, visualizationColors, fontFamily, widgetHeaderAlignment, widgetCornerRadius.
- spec.frame: title, showTitle, description, showDescription.
- displayName e format dentro das encodings.
- Cor por série ou por valor: encodings.color.scale.mappings com {"value": "...", "color": "#RRGGBB"} (hex puro, sem objeto).
- mark.layout de barras (group, stack, stack-100) quando o Qlik usa empilhado ou agrupado.
- label e legend quando o Qlik mostra ou esconde rótulos e legenda.
- position (x, y, width, height) apenas para recuperar proporções da pasta Qlik, sem trocar a ordem de leitura e sem sobrepor widgets. A grade tem 12 colunas.
- lines dos widgets de texto, mantendo o conteúdo e ajustando só a marcação (títulos, negrito).
- displayName das páginas.

COMO TRADUZIR O TEMA QLIK
- "palettes.data" (a paleta categórica em uso) → theme.visualizationColors, na mesma ordem. Use de 6 a 8 cores. Se a paleta Qlik for uma escala de um tom só, mantenha as cores e avise que categorias vizinhas podem ficar parecidas.
- "dataColors.primaryColor" → primeira cor de visualizationColors (série única usa essa cor).
- "backgroundColor" da pasta → canvasBackgroundColor.light; fundo dos objetos ("object.backgroundColor", se houver) → widgetBackgroundColor.light; widgetBorderColor igual ao fundo do objeto quando o Qlik não mostra borda.
- "color" (texto) e "object.title.main.color" → fontColor.light. No AI/BI, essa cor também pinta o número dos counters.
- Cor de seleção ou destaque do tema → selectionColor.light.
- "fontFamily" → theme.fontFamily. Se a fonte não estiver entre as do AI/BI, use a sans-serif disponível mais parecida e registre a troca.
- Gere também a variante "dark" de cada cor do tema, com contraste legível, mantendo a mesma família de cores.
- "_variables" (@nome) devem ser resolvidas para o hex antes de usar.

CORES DOS OBJETOS
- color.mode "primary" ou "auto" → não precisa mapping; a cor vem da paleta.
- color.mode "byDimension" com color map de item mestre (valor → cor) → encodings.color.scale.mappings com os mesmos valores e cores, só se o widget já tiver essa dimensão em encodings.color.
- color.mode "byMeasure" ou "byExpression" → não reproduza; registre como impossível sem mudar a consulta.
- Medida mestra com coloring.baseColor e série única → mantenha a série nessa cor colocando-a como primeira cor de visualizationColors apenas se todas as séries únicas do painel usarem a mesma cor; caso contrário registre a diferença.
- KPI com "conditionalColors" (faixas vermelho/amarelo/verde) → o counter do AI/BI não aceita cor por widget. Não tente colocar "color" no counter. Registre como impossível e sugira frame.description com a faixa de referência.

FORMATOS NUMÉRICOS
- qType "M" ou qFmt com símbolo de moeda → number-currency com o currencyCode correspondente (R$ → BRL).
- qFmt terminando em % → number-percent (o valor já está entre 0 e 1). Respeite as casas decimais de qDec.
- qType "F" com separador de milhar → number-plain; abreviação "compact" só se o Qlik abrevia (K, M, mi, bi). Sempre que usar abbreviation, informe decimalPlaces.
- Não use format.type "number" em counters (gera aviso no AI/BI).

TÍTULOS E TEXTOS
- Títulos, subtítulos e notas de rodapé do Qlik vão para frame.title e frame.description, com o mesmo texto.
- Mantenha os títulos das páginas iguais aos nomes das pastas.
- Não invente textos, metas ou comentários que não existam no Qlik.

LIMITES DO AI/BI QUE VOCÊ DEVE ASSUMIR
- Não há imagem de fundo, gradiente, transparência por objeto, cor de texto por widget nem fonte por widget.
- Seleção associativa do Qlik não existe; não tente simular com cores.
- Se algo do Qlik não tiver equivalente, deixe como está e registre.

RESPOSTA
1. O JSON completo do dashboard, válido, pronto para importar, num único bloco de código.
2. Depois do JSON, uma tabela com uma linha por decisão visual: elemento do Qlik | valor no Qlik | o que foi feito no AI/BI | situação (mantido, aproximado, impossível).
3. Uma lista curta do que exige ajuste manual no editor.
Não escreva nada além disso.
````

## Conferir antes de importar

O verificador compara o JSON novo com o gerado pelo passo 09 e aponta qualquer mudança fora da apresentação:

```bash
python src/qlik_dashboard.py conferir <app>.lvdash.json <app>_visual.lvdash.json
```

Sem saída e com código 0, a estrutura foi preservada. Com divergências, descarte o arquivo ou peça a correção mostrando a lista.

Para aplicar no rascunho existente, mantendo o mesmo link:

```bash
databricks lakeview update <dashboard_id> --serialized-dashboard "$(cat <app>_visual.lvdash.json)" -p <perfil>
```

O passo 09 percebe essa edição e, nas execuções seguintes, não sobrescreve o rascunho; o JSON estrutural novo continua sendo gravado no volume para comparação.
