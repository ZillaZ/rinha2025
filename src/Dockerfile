FROM thevlang/vlang:debian

WORKDIR /usr/src/rinha
RUN apk add curl libpq-dev
COPY . ./
EXPOSE 9000
EXPOSE 6001
EXPOSE 6002
CMD ["v", "crun", "."]
