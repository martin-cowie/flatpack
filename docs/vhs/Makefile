demo.gif: demo.tape compose.yaml config.toml message.json
	docker compose up -d --build --wait flatpack
	docker compose build client
	vhs $<; status=$$?; docker compose down; exit $$status
