FROM node:26.15.0
WORKDIR /test
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund

COPY . ./
RUN cp cert/ca.crt /usr/local/share/ca-certificates/ && update-ca-certificates

CMD ["sh", "./start_test_server.sh"]
