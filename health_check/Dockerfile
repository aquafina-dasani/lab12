FROM python:3.10

LABEL maintainer="ncao5@my.bcit.ca"

RUN mkdir /app
COPY ./requirements.txt /app/requirements.txt
WORKDIR /app
RUN pip3 install -r requirements.txt

COPY . /app

# The app runs as 'nobody' for security
RUN chown -R nobody:nogroup /app
USER nobody

# Match the port to your assignment requirements
EXPOSE 8120

ENTRYPOINT [ "python3" ]
CMD [ "app.py" ]