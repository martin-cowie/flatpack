Set Margin 10
Require docker
Output demo.gif
Set FontSize 24
Set Width 900

Hide
Type "docker compose run --rm client"
Enter
Sleep 5s
Type "clear"
Enter
Sleep 1s
Show

Type "lftp flatpack"
Enter
Sleep 1s

Type "put message.json"
Enter
Sleep 1s

Type "cat message.json"
Enter
Sleep 1s

Type "site send message.json"
Enter
Sleep 1s

Type "quit"
Enter
Sleep 10s

Hide
Type "exit"
Enter
