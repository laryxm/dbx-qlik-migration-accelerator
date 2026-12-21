# Arquivos de entrada e dados a reprocessar

A Entrada separa dois assuntos: onde receber os arquivos exportados do Qlik e onde estão as tabelas que serão reprocessadas. Escolher um catálogo de arquivos ou enviar um QVD **não carrega tabelas no Bronze**.

## Fluxo da Entrada

1. Escolha **Demonstração** ou **Ambiente de desenvolvimento**. Cada nova abertura exige essa escolha. A demo usa um catálogo e schemas próprios; desenvolvimento nunca executa a simulação.
2. Em **Arquivos de entrada**, escolha:
   - **Já estão no Workspace**: informe catálogo, schema, volume e, se necessário, subpasta da origem. O app mostra um plano e pede autorização para copiar para sua área gerenciada. A origem é somente leitura, sem alteração, movimentação ou concessão automática de escrita. Se os arquivos já estão na área gerenciada desta instalação, basta revisá-los, sem nova cópia.
   - **Fazer upload**: selecione o catálogo da área de entrada e envie arquivos pelo navegador quando ela estiver pronta. O app organiza os tipos nas subpastas `inventario`, `scripts`, `qvd` e `apps`.
3. Confira o destino mostrado por **catálogo, schema, volume e caminho**. O schema `<prefixo>_dev_entrada` e o volume `arquivos` são gerados pelo acelerador. O catálogo de resultados pode ser diferente. **Continuar** salva a seleção e, se necessário, solicita apenas a criação/conferência da estrutura, sem gerar amostra ou executar migração. O resumo lista também os demais schemas de controle/resultados que serão preparados.
4. Em **Dados a reprocessar**, escolha planejar a ingestão ou informar tabelas já ingeridas. O catálogo das tabelas é independente do catálogo dos arquivos.
5. Use **Revisar arquivos**, confira a lista e marque a confirmação final antes de executar. Entrada vazia em desenvolvimento não pode ser aprovada. Alterar seleção, enviar ou copiar arquivos invalida a confirmação.

O upload aparece antes da conferência final, após confirmar uma área pronta em **Continuar**. Ele não exige arquivos previamente enviados. Após upload, a tela preserva o modo e a seleção.

## Preservação de recursos existentes

A prévia distingue recurso ausente, recurso existente e consulta sem acesso. Falta de permissão nunca é apresentada como pasta vazia. Para reutilizar uma área gerenciada, IDs/proprietários devem corresponder ao registro de criação desta instalação. Namespaces preexistentes sem procedência não são adotados.

Upload e cópia não sobrescrevem nomes existentes. A cópia exige plano atual e confirmação explícita, confere metadados/identidade novamente antes de gravar e informa os arquivos já gravados em falha parcial, sem apagar a origem ou fazer rollback destrutivo. A confirmação do upload também identifica a área exibida, para impedir mudança silenciosa de destino por outra sessão.

Arquivos via navegador e cópia entre volumes têm limite de 512 MB por operação de upload/cópia. ZIP expandido também é limitado a 512 MB. Para arquivos maiores, use as subpastas exibidas no volume gerenciado e confira novamente. O ZIP enviado pelo navegador é expandido; um ZIP já no volume não é descompactado pela cópia. Nomes de arquivo duplicados entre subpastas do ZIP/origem bloqueiam a operação.

Tipos organizados automaticamente: `.qvs`, `.qvd`, `_medidas.json` e `.csv`. TXT, XLSX e outros tipos não são convertidos automaticamente. Os `.qvs` podem ser clássicos ou no padrão Qlik Deployment Framework (QDF), com variáveis `vG.*`/`vL.*`; veja [Scripts QDF](scripts-qdf.md). Scripts Qlik recebidos em TXT devem ser preparados como QVS; planilhas auxiliares precisam de tratamento de ingestão/mapeamento próprio.

## Planejar ingestão não é executar ingestão

**Planejar a ingestão** permite 01, 03, 04 e 05. A etapa 05 grava a especificação de ingestão e encerra antes da chamada ao modelo/conversão SQL. Publicação, semântica e paridade (06–08) são bloqueadas pelo app e pelos próprios notebooks neste modo, inclusive em execução direta fora do app.

A especificação atual sugere origem/destino, chaves, cursor, carga completa ou incremental e pontos de atenção. Precisa de revisão técnica: ela não cria conexões, não executa conectores e não substitui o tratamento de views, funções ou regras na origem.

**Tabelas já estão no Databricks** identifica `catalogo.schema` das fontes ingeridas. Os nomes e contratos devem atender ao mapeamento validado pelo conversor; selecionar qualquer schema não resolve automaticamente diferenças de nomes/grão/tipos. O acelerador atual não transforma upload de arquivos em uma ingestão automática para essas tabelas.

A preparação da área de arquivos não amplia privilégios sobre um Bronze externo. Acessos às tabelas de origem dependem de concessão prévia do administrador ou da preparação da execução explicitamente confirmada, conforme as permissões do executor.

## O que um load script comprova sobre a conexão

`LIB CONNECT TO 'nome'` identifica uma conexão configurada no Qlik. O nome pode indicar Oracle, mas não comprova driver, JDBC/ODBC, rede ou configuração. Para definir a estratégia de ingestão, são necessários metadados da conexão, objetos/definições consultados, frequência, corte, chaves e tratamento de alterações/deleções. Não envie senhas ou tokens nos arquivos.
