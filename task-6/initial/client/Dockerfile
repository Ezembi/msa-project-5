FROM alpine:3.20

RUN apk add --no-cache curl bash

COPY run-client.sh /run-client.sh
RUN chmod +x /run-client.sh

ENTRYPOINT ["/run-client.sh"]
