- **Teams rides out a short database interruption.** A Teams process that cannot
  reach the database for 140 seconds stops, so that another can take over what
  was waiting once the database has released the old process's lock. Unless a
  clean stop was recorded, that takes about three minutes; senders of messages
  then over 10 minutes and up to 24 hours old are asked to resend, where Daimon
  may post.
