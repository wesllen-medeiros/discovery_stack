# Bot de Automação Bitrix – Criação e Organização de Cards de Unidade

Este projeto tem como objetivo automatizar o processo de separar as unidades por meio de uma interface web, utilizando a plataforma bitrix.

A automação foi desenvolvida com o uso de bibliotecas da ferramenta Python RPA Dev Studio 2, adquirida pela empresa Maxipas.

A estrutura adotada neste projeto não segue integralmente o modelo padrão do Python RPA Dev Studio 2, permitindo maior flexibilidade na organização do código conforme as necessidades específicas do processo.

Cada página do projeto contará com um detalhamento completo do fluxo automatizado correspondente, facilitando o entendimento e a manutenção da solução.

## Requisitos

- Python 3.13+
- ChromeDriver

## Instalação
Para instalar as dependências necessárias, basta executar o comando abaixo

```bash
pip install -r requirements.txt
```

## Criação do executável
Para criar o .exe e .spec do bot, basta  as executar o comando abaixo

```bash
pyinstaller --onedir --name=<NomeRobo> <caminho/do/bot>
```
Após a execução, é necessário fazer alterações no .spec para reconhecimento do 
caminho correto.

- No pathex alterar para 
```bash
pathex=['.'],
```

- No datas alterar para 
```bash
datas=[('src/**/*', 'src')],
```