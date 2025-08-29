Rotas para envio principais:

/send → envia o e-mail a ser processado

/track/open/:emailId → registra evento de abertura

/track/click/: → registra evento de clique

Resumo Email Worker
Processa o envio dos e-mails, configura automaticamente o rate limit baseado nos e-mails não entregues, checa o rate por domínio e ajusta dinamicamente quantos e-mails são enviados por minuto com base no feedback dos provedores (bounces), mantendo uma boa reputação do sender.

Resumo Email Provider
Processa o envio dos e-mails, verifica falhas para fazer a troca da ferramenta de envio por meio de circuit break e aplica os pixels.