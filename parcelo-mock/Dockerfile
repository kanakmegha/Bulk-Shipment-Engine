FROM node:22-alpine
WORKDIR /app
COPY src/ /app/
RUN chmod +x /app/run_scenario.sh
EXPOSE 4000
HEALTHCHECK --interval=5s --timeout=2s --retries=10 CMD wget -qO- http://127.0.0.1:4000/health || exit 1
ENTRYPOINT ["node", "/app/cli.mjs"]
CMD ["serve", "--seed", "42", "--brownout"]
