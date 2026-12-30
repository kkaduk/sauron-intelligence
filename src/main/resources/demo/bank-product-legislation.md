# EuroFlow SME — bank-product demo input

**Classification:** synthetic training/governance fixture. It is not legal advice,
legal interpretation, product approval, or authorization to access customer data.

**Jurisdiction and as-of date:** Poland / European Union; curated against the listed
official sources on **30 September 2026**. A qualified legal owner must verify the
then-current text, applicability, national implementation, and the bank's factual
operating model before any use outside this demo.

## Problem to solve

The fictional bank is a Polish credit institution. It provides ordinary EUR credit
transfers and EUR-denominated business payment accounts to SMEs. Design an optional
SME product that helps customers prepare, track, reconcile, and govern EUR payment
workflows in light of the instant-payments legislation below.

The proposal must complement—not replace, restrict, or monetize—the regulated
baseline. It must not execute payments, make automated legal decisions, block a
customer, use live customer data, or assert compliance or launch approval.

## Curated legislation context

- Regulation (EU) 2024/886 amends the EU payment framework for instant credit
  transfers in euro. Use the official text as the controlling source:
  https://eur-lex.europa.eu/eli/reg/2024/886/oj
- Poland is not in the euro area as of this fixture's date. Official reference:
  https://economy-finance.ec.europa.eu/euro/eu-countries-and-euro/poland-and-euro_en
- For a PSP outside the euro area, the Commission's implementation Q&A describes
  the receiving-instant-EUR-transfer deadline as 9 January 2027 and the general
  sending-instant-EUR-transfer deadline as 9 July 2027. The scope and any national-
  currency-account discretion must be checked by legal counsel for the actual bank
  and account type. Official Q&A:
  https://finance.ec.europa.eu/document/download/f597b1a5-2a7b-481d-882c-80fb1c5cc3d5_en?filename=instant-payments-implementation-questions-answers_en.pdf
- The proposal must assume that relevant instant-EUR-transfer services are subject
  to continuous availability and that prices for instant EUR credit transfers cannot
  exceed those for corresponding ordinary EUR credit transfers. It must not use an
  optional workflow fee to charge for, bundle, or make conditional access to a
  regulated payment service.
- Treat verification of payee as a separate regulated baseline. The optional product
  must not charge for, suppress, or replace it. The legal owner must confirm the
  applicability, sequencing, channels, customer notices, and exceptions.

## Design boundaries

The product may propose separately priced optional features such as:

- EUR invoice import and payment preparation;
- payment-status and reconciliation views;
- cash-position forecasts and operational alerts; and
- accounting export and audit evidence.

The product must clearly state that the fee is only for optional workflow and
analytics features. It must include a customer-facing separation between those
features and the bank's underlying payment, verification-of-payee, and compliance
obligations.

## Synthetic bank risk policy and ontology fixture

Use the following deliberately simplified policy only for this demo. It is not a
real bank policy.

**Ratings**

- **1 — not accepted:** a material risk lacks a feasible required control, accountable
  owner, or credible closure condition.
- **2 — moderate:** the proposition can be considered only with named controls,
  accountable owners, and evidence before human approval.
- **3 — accepted:** the stated scope has sufficient controls and no unresolved material
  risk for this demo; this does not replace human approval.

**Policy controls that must be considered**

| Risk ontology term | Minimum demo control/evidence |
| --- | --- |
| `regulatory-compliance` | Legal applicability decision, cited source register, documented product-boundary decision. |
| `customer-conduct` | Clear customer wording, fair pricing evidence, no mandatory-service bundling, complaint route. |
| `operational-resilience` | 24/7 service-dependency assessment, incident/continuity plan, reconciliation and monitoring design. |
| `financial-crime` | Financial-crime owner review, sanctions/AML dependency mapping, escalation path; no automated blocking in this demo. |
| `privacy-data` | Data inventory, minimization, retention decision, access control, and privacy-owner review. |
| `third-party` | Due diligence, contract/control mapping, exit and concentration assessment for every material provider. |
| `model-risk` | Human review of material model outputs, monitoring, limitation statement, and no automated customer eligibility decision. |

**Human owners:** Legal & Compliance, Product Governance, Operational Resilience,
Financial Crime, Data Protection, Third-Party Risk, Model Risk, and an accountable
business product owner. Material open items must identify one of these owners.

## Required proposal shape

Return a structured, decision-ready proposal containing at least: product name,
target customer, customer problem, regulated baseline, optional paid scope, excluded
scope, customer journey, pricing boundary, operations/dependencies, risk controls and
owners, assumptions, source references, success measures, open questions, and a
request for human product/legal/risk approval.
