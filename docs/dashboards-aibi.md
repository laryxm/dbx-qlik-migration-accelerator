# Pastas do Qlik para dashboards AI/BI

O passo 09 recria as pastas (sheets) de cada app Qlik como um dashboard AI/BI. Cada app vira um dashboard e cada pasta vira uma página. Os objetos consultam as metric views criadas no passo 07, então uma medida mestra aparece com a mesma definição no dashboard, no Genie e no SQL.

A conversão é determinística: não usa IA nem lê linhas de dados. O que não tem equivalente seguro não é aproximado; fica marcado na página e na tabela `dash_objeto`.

## O que o passo precisa

- `NomeDoApp_pastas.json` na pasta `apps/` da entrada. É opcional: sem ele, o passo 09 termina sem criar nada.
- `NomeDoApp_medidas.json` do mesmo app, para resolver as medidas mestras.
- Passo 07 executado, com as metric views criadas e testadas (`sem_medida.teste = 'ok'`).
- Um SQL warehouse. O job recebe `warehouse_id` na instalação; instalações antigas usam o warehouse do app.

## Formato do `_pastas.json`

```json
{
  "app": "APP_PainelCustoAssistencial",
  "titulo": "Painel de Custo Assistencial",
  "grade": {"colunas": 24, "linhas": 12},
  "pastas": [
    {
      "id": "s01",
      "titulo": "Visão geral",
      "descricao": "Texto opcional exibido no topo da página.",
      "objetos": [
        {"id": "k01", "tipo": "kpi", "titulo": "Custo Assistencial",
         "medidas": [{"ref": "m01"}],
         "posicao": {"col": 0, "row": 1, "colspan": 6, "rowspan": 2}},
        {"id": "g01", "tipo": "linechart", "titulo": "Custo por competência",
         "dimensoes": ["Competência"], "medidas": [{"ref": "m01"}, {"ref": "m02"}],
         "posicao": {"col": 0, "row": 3, "colspan": 14, "rowspan": 5}}
      ]
    }
  ]
}
```

| Campo | Regra |
|---|---|
| `app` | Igual ao campo `app` do `_medidas.json` e ao nome do `.qvs` do app. |
| `tipo` | `qInfo.qType` do objeto no Qlik (`kpi`, `barchart`, `linechart`, `combochart`, `piechart`, `table`, `pivot-table`, `filterpane`, `text-image`...). |
| `medidas` | `{"ref": "<qId>"}` para medida mestra (o `qLibraryId` do objeto), `{"titulo": "..."}` ou `{"expressao": "Sum(...)"}`. Uma expressão inline só é aceita se for igual à de uma medida mestra (ignorando espaços e maiúsculas). Opcional: `rotulo` e `formato` (`moeda`, `percentual`, `numero`). |
| `dimensoes` | Nome do campo no Qlik (`"Tipo Guia"`) ou `{"campo": "...", "rotulo": "..."}`. O nome é normalizado como no restante do acelerador (`tipo_guia`) e precisa existir na metric view. Dimensões calculadas (`=...`) não são convertidas. |
| `posicao` | Célula na grade da pasta (`col`, `row`, `colspan`, `rowspan`), como em `cells` da pasta. Sem posição, o objeto vai para o fim da página. |
| `linhas_pivot` | Na tabela dinâmica, quantas dimensões vão nas linhas; as demais vão nas colunas. |
| `texto` | Conteúdo dos objetos `text-image`. |
| `localizacao` | No `map`, os campos da camada de pontos: `{"latitude": "NR_LATITUDE", "longitude": "NR_LONGITUDE"}` (no Qlik, o campo de localização da camada). Sem ele, o passo 09 procura latitude/longitude, UF ou país entre as dimensões. |

Para extrair do Qlik: abra o app pela Engine API, liste as pastas com `GetObjects` (`qTypes: ["sheet"]`), leia `cells` de cada pasta e, para cada objeto, `GetProperties` (`qHyperCubeDef.qDimensions`, `qHyperCubeDef.qMeasures` com `qLibraryId` ou `qDef.qDef`). Não exporte dados, só a definição.

## Equivalências

| Qlik | AI/BI | Observação |
|---|---|---|
| App | Dashboard | Nome `[Qlik] <titulo>` (`dashboards.prefixo_nome`). |
| Pasta | Página | Cabeçalho com título e descrição da pasta. |
| KPI | Counter | Uma medida. Com mais de uma, usa a primeira e registra ressalva. |
| Barras, linhas, pizza | Bar, line, pie | Duas dimensões e uma medida viram cor por série. |
| Combo | Barras agrupadas | Ressalva: eixo secundário precisa de revisão. |
| Tabela, tabela dinâmica | Table, pivot | |
| Filter pane | Filtros da página | Período vira intervalo de datas; o resto, seleção múltipla. Cada filtro age sobre os datasets da página que têm o campo. |
| Texto e imagem | Texto | Expressões `$(=...)` aparecem como texto fixo, com ressalva. |
| Mapa com latitude e longitude | Symbol-map | Uma medida colore e dimensiona os pontos. |
| Mapa por UF ou país | Choropleth-map | UF em sigla (`SG_UF`, `UF`) vira `BR-SP` (ISO); nome do estado (`NM_ESTADO`) casa por nome. Confira estados sem cor. |
| Mapa por campo não geográfico (ex.: regional) | Barras | Ressalva: para virar mapa, traga UF, país ou latitude/longitude ao Gold e à metric view. |
| Gauge, treemap, extensões, botões | Pendência na página | Recriar à mão, com a regra revisada. |

Os valores monetários usam `dashboards.moeda` (padrão `BRL`). Percentuais saem como razão (0 a 1), como nas metric views.

## Validação

1. A estrutura do JSON é conferida antes de criar qualquer coisa: datasets, nomes, campos de cada widget e posições sem sobreposição.
2. Cada widget convertido tem sua consulta executada na metric view (`SELECT <dimensões>, MEASURE(...) ... LIMIT 5`). Se falhar, o objeto vira pendência (`falhou`) e o resto do dashboard segue.
3. A paridade dos números continua no passo 08 (N4). O passo 09 não refaz a comparação; ele reaproveita as medidas já testadas.

## Rascunho, publicação e edição manual

- O dashboard é criado como **rascunho** em `<área de trabalho da execução>/dashboards` (ou em `dashboards.pasta`).
- `dashboards.publicar: true` publica ao final do passo, sempre **sem credencial embutida**: cada leitor consulta com o próprio usuário e o row filter do Section Access vale por pessoa.
- Se alguém editar o rascunho no workspace, a próxima execução não sobrescreve. O estado fica `preservado_edicao_manual` e o JSON novo é gravado só no volume, para comparação.
- Um dashboard com o mesmo nome na pasta, sem vínculo com o acelerador, não é adotado nem sobrescrito.
- Na demonstração, o dashboard entra no registro de procedência da demo.

## Onde ficam os resultados

| O quê | Onde |
|---|---|
| Situação de cada objeto | `<controle do modo>.dash_objeto` |
| Dashboard por app (id, link, cobertura, estado) | `<controle do modo>.dash_painel` |
| JSON do dashboard | `/Volumes/<controle do modo>/arquivos/saida/dashboards/<app>.lvdash.json` |
| Tela | aba **9 · Dashboards** do app, com link do rascunho e download dos JSONs |

## Identidade visual do Qlik

O passo 09 usa o tema padrão do acelerador. Para aproximar cores, fontes, formatos e títulos do painel original, use o [prompt de identidade visual](prompt-identidade-visual-qlik.md) com o tema do app Qlik. Ele só altera a apresentação, e `python src/qlik_dashboard.py conferir` recusa um JSON que mexa em datasets, consultas, campos ou tipos de widget.

## Limitações

- A seleção associativa do Qlik não existe no AI/BI: um filtro só age nos datasets que têm o campo.
- Expressões que dependem da seleção do usuário, variáveis em títulos e cores por expressão não são convertidas.
- Os datasets apontam para a metric view com catálogo e schema deste ambiente (`asset_name`). Para levar o `.lvdash.json` a hml ou prd, ajuste esses nomes antes de importar.
- Medidas inline sem medida mestra equivalente ficam fora do widget. Cadastre-as como medida mestra (ou inclua na metric view) e rode 07 e 09 de novo.

## Simular o painel do Qlik para slides

Para mostrar o antes e depois sem abrir o Qlik, `tools/simular_painel_qlik.py` desenha cada pasta no estilo do Qlik Sense, a partir dos mesmos `_pastas.json` e `_medidas.json` e dos QVDs do modelo do app. As medidas mestras são calculadas com pandas a partir das expressões (`Sum`, `Count DISTINCT`, razões e set analysis com valores fixos). Expressão fora disso aparece no objeto como "não simulada", sem valor inventado.

```bash
pip install pandas pyqvd
python tools/simular_painel_qlik.py \
  --pastas src/qlik_amostra/apps/APP_PainelCustoAssistencial_pastas.json \
  --medidas src/qlik_amostra/apps/APP_PainelCustoAssistencial_medidas.json \
  --qvd FatoCustoAssistencial.qvd --qvd FatoSinistralidade.qvd \
  --saida /tmp/painel_qlik --png
```

Na demo, os QVDs ficam em `/Volumes/<catalogo>/<prefixo>_demo_entrada/arquivos/qvd/` depois do passo 02. Com `--png`, o Chrome gera um print 1600x900 por pasta. É uma simulação visual, não um print do Qlik. Os valores vêm dos QVDs; use só com dados sintéticos ou autorizados.
