Set Margin 10
Require lftp
Output demo.gif
Set FontSize 24
Set Width 900

Type "lftp -p 2121 localhost"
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
