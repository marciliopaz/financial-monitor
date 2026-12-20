CREATE DATABASE prefect;
CREATE DATABASE financial_monitor;
\connect financial_monitor
CREATE TABLE IF NOT EXISTS cotacoes (ticker TEXT NOT NULL, data_cotacao TIMESTAMPTZ NOT NULL, preco NUMERIC(24,8) NOT NULL, PRIMARY KEY(ticker,data_cotacao));
CREATE TABLE IF NOT EXISTS indicadores (ticker TEXT NOT NULL, data_cotacao TIMESTAMPTZ NOT NULL, sma20 NUMERIC(24,8), rsi14 NUMERIC(12,6), PRIMARY KEY(ticker,data_cotacao));
CREATE TABLE IF NOT EXISTS alertas (ticker TEXT NOT NULL, data_cotacao TIMESTAMPTZ NOT NULL, tipo TEXT NOT NULL, mensagem TEXT NOT NULL, PRIMARY KEY(ticker,data_cotacao,tipo));
