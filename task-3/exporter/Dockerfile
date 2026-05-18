FROM alpine:3.20

RUN apk add --no-cache bash postgresql16-client coreutils

COPY export.sh /usr/local/bin/export.sh
RUN chmod +x /usr/local/bin/export.sh

ENTRYPOINT ["/usr/local/bin/export.sh"]
