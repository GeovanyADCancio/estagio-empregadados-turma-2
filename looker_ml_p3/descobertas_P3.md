# P3 · Valor do pedido: descobertas do modelo

Squad 2 · Vendas em tempo real · Dupla José & Tiago. Números da execução no Databricks de 26/11/2026
(notebooks 07 a 11). Página publicada em 03/12/2026 no relatório do Data Studio.

## Cards do topo

| Número | Rótulo | Linha de apoio |
|---|---|---|
| R$ 123 | Erro médio por pedido (v4) | teste do tempo real, 367 pedidos |
| −36% | Erro em relação ao baseline | baseline = ticket médio por categoria no tempo real |
| 58% | Pedidos com erro até R$ 50 | era 36% na primeira versão |
| 2,5× | Erro sem o tamanho do carrinho | histórico: de R$ 122 para R$ 306; tempo real sem fora da curva: 1,5× |

## 1. O valor do pedido vem do carrinho

Imagem: `01_ablacao_grupos.png`

Retreinamos o modelo tirando um grupo de informações por vez. Sem o tamanho do carrinho (itens, unidades,
categorias e unidades por item), o erro médio no histórico sobe de R$ 122 para R$ 306. Sem a categoria dominante, sobe R$ 23. Hora,
dia, período, forma de pagamento e UF saem juntos sem mudar o erro. O ticket depende do que vai no carrinho, não
de quando, de onde ou de como a compra é paga. As informações do carrinho só existem com ele fechado, quando o
valor já pode ser somado pelos preços. O modelo ajuda a entender o que forma o valor do pedido, não a prever a
venda antes dela.

## 2. Variável mais usada não é variável indispensável

Imagem: `02_importancia_x_necessidade.png`

Na primeira versão do modelo, a quantidade de unidades tinha 77% da importância. Na versão final, tirá-la não muda
o erro, porque ela se calcula a partir de outras duas variáveis: itens e unidades por item. Já a categoria dominante,
com 12% da importância na primeira versão, é a única que faz falta sozinha, provavelmente porque nenhuma outra informa a
faixa de preço do carrinho.

## 3. O pedido do tempo real é outro perfil

Imagem: `03_historico_x_tempo_real.png`

No histórico o pedido médio é de R$ 842, com 21,6 itens. No tempo real, R$ 274, com 5,1 itens. Um modelo treinado
só no histórico erra o nível do ticket do tempo real. Por isso o modelo final aprende com as duas fontes juntas e
sabe de qual delas vem cada pedido.

## 4. Poucos pedidos com preço fora da curva pesam muito

Imagem: `04_fora_da_curva.png`

Em todo o tempo real, 4,8% dos pedidos têm algum item com preço 5 vezes ou mais acima do preço de lista, e eles
somam 22% da receita. No teste do modelo, 15 dos 367 pedidos são desse tipo e concentram 92% do erro quadrático,
porque nenhuma variável do modelo indica esse preço. Vale conferir se são preços reais ou erro de cadastro.

## 5. Cada versão tem erro médio menor que a anterior

Imagem: `05_evolucao_v1_v4.png`

A primeira versão, treinada só no histórico, erra R$ 151 por pedido no tempo real. Ajustar o nível ajuda um pouco
(R$ 140). O ganho maior veio de treinar com histórico e tempo real juntos (R$ 126). Tirar do treino os pedidos com
preço fora da curva fecha em R$ 123, 36% abaixo do baseline. Nos pedidos sem preço fora da curva, o erro vai de
R$ 108 para R$ 76. O teste é o mesmo para todas as versões: 367 pedidos, 346 deles de 08/10. O R² com os 367 pedidos
fica baixo e não melhora (0,08 na v1 e 0,06 no v4), porque os 15 pedidos fora da curva concentram 92% do erro
quadrático do v4; sem eles, vai de 0,32 a 0,49.

## 6. LightGBM e CatBoost empatam na configuração final

Imagem: `06_lightgbm_x_catboost.png`

Nos mesmos dados, os dois algoritmos erram praticamente o mesmo na configuração final (R$ 122,6 × R$ 122,7,
empate no teste estatístico). Dos cinco cenários, o CatBoost só ganha no c (treino só com o tempo real, R$ 9,87 a
menos); sem os pedidos fora da curva (d), empata. Ficou o
LightGBM: na configuração final ele treinou em 2 s contra 27 s; nos cenários a, c e d, foi de 2,6 a 4,6 vezes mais
rápido (uma medição em cada).

## 7. O v4 erra menos que o baseline nos quatro dias

Imagem: `07_validacao_por_dia.png`

Retreinando a receita do v4 até a véspera e testando em cada dia, ela erra menos que o baseline nos quatro dias, com
ou sem os pedidos de preço fora da curva. Contra um modelo treinado só no tempo real, com todos os pedidos ela ganha
em 03 e 08/10; em 05 e 07/10 erra R$ 7 e R$ 12 a mais, diferença que o teste estatístico trata como empate. Sem os de
preço fora da curva, erra menos nos quatro (sem teste estatístico). Os dias têm 107, 111, 202 e 693 pedidos, e 08/10
inclui os 346 do teste principal. A diferença entre os dois cenários mostra quanto esses poucos pedidos pesam no resultado.

## Observação

Quando duas categorias empatam em unidades no pedido, a categoria dominante é a de maior valor em reais. Assim, um
pouco do valor que o modelo estima entra em uma das variáveis; o efeito não foi medido.
