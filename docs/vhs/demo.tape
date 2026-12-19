Set Padding 10
Require docker
Output demo.gif
Set FontSize 24
Set Width 900

Hide
Type "docker compose run --rm client"
Enter
Sleep 5s
Type `echo 'set cmd:prompt "\[\e[1;33m\]lftp \h:\w> \[\e[0m\]"' > ~/.lftprc`
Enter
Sleep 1s
Type "clear"
Enter
Sleep 1s
Show

Type "lftp flatpack"
Enter
Sleep 1s

Type "Log into Flatpack with my Kafka creds"
Sleep 3s
Backspace@100ms 37
Type "user alice"
Enter
Type "password123"
Enter


Type "put message.json"
Enter
Sleep 1s

Type "dir"
Enter
Sleep 1s

Type "site hash -a md5 message.json"
Enter
Type "!md5sum message.json"
Enter
Type "The local and remote files match"
Sleep 3s
Backspace@100ms 32

Type "Let's send the message to Kafka"
Sleep 3s
Backspace@100ms 31

Type "site send message.json"
Enter
Sleep 1s

Type "Delivery successful"
Sleep 3s
Backspace@100ms 19

Type "quit"
Enter
Sleep 10s

Hide
Type "exit"
Enter
