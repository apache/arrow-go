	.text
	.intel_syntax noprefix
	.file	"base_arithmetic.cc"
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5                               # -- Begin function arithmetic_binary_avx2
.LCPI0_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_binary_avx2
	.p2align	4, 0x90
	.type	arithmetic_binary_avx2,@function
arithmetic_binary_avx2:                 # @arithmetic_binary_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB0_246
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB0_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB0_90
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB0_246
# %bb.4:
	cmp	edi, 7
	jg	.LBB0_169
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_175
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_192
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_246
# %bb.8:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.9:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_204
# %bb.10:
	xor	esi, esi
	jmp	.LBB0_209
.LBB0_11:
	cmp	edi, 7
	jg	.LBB0_18
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_24
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_36
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_246
# %bb.15:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.16:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_48
# %bb.17:
	xor	esi, esi
	jmp	.LBB0_53
.LBB0_90:
	cmp	edi, 7
	jg	.LBB0_97
# %bb.91:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_103
# %bb.92:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_115
# %bb.93:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_246
# %bb.94:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.95:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_127
# %bb.96:
	xor	esi, esi
	jmp	.LBB0_132
.LBB0_169:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_213
# %bb.170:
	cmp	edi, 11
	je	.LBB0_225
# %bb.171:
	cmp	edi, 12
	jne	.LBB0_246
# %bb.172:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.173:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_237
# %bb.174:
	xor	esi, esi
	jmp	.LBB0_242
.LBB0_18:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_57
# %bb.19:
	cmp	edi, 11
	je	.LBB0_69
# %bb.20:
	cmp	edi, 12
	jne	.LBB0_246
# %bb.21:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.22:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_81
# %bb.23:
	xor	esi, esi
	jmp	.LBB0_86
.LBB0_97:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_136
# %bb.98:
	cmp	edi, 11
	je	.LBB0_148
# %bb.99:
	cmp	edi, 12
	jne	.LBB0_246
# %bb.100:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.101:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_160
# %bb.102:
	xor	esi, esi
	jmp	.LBB0_165
.LBB0_175:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.176:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_178
# %bb.177:
	xor	edi, edi
	jmp	.LBB0_188
.LBB0_192:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.193:
	mov	r10d, r9d
	cmp	r9d, 64
	jae	.LBB0_195
# %bb.194:
	xor	esi, esi
	jmp	.LBB0_200
.LBB0_24:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.25:
	mov	r10d, r9d
	cmp	r9d, 128
	jae	.LBB0_27
# %bb.26:
	xor	esi, esi
.LBB0_32:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_34
	.p2align	4, 0x90
.LBB0_33:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rsi]
	add	al, byte ptr [rdx + rsi]
	mov	byte ptr [r8 + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_33
.LBB0_34:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_35:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rsi]
	add	al, byte ptr [rdx + rsi]
	mov	byte ptr [r8 + rsi], al
	movzx	eax, byte ptr [rcx + rsi + 1]
	add	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], al
	movzx	eax, byte ptr [rcx + rsi + 2]
	add	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], al
	movzx	eax, byte ptr [rcx + rsi + 3]
	add	al, byte ptr [rdx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], al
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_35
	jmp	.LBB0_246
.LBB0_36:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.37:
	mov	r10d, r9d
	cmp	r9d, 64
	jae	.LBB0_39
# %bb.38:
	xor	esi, esi
	jmp	.LBB0_44
.LBB0_103:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.104:
	mov	r10d, r9d
	cmp	r9d, 128
	jae	.LBB0_106
# %bb.105:
	xor	esi, esi
	jmp	.LBB0_111
.LBB0_115:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.116:
	mov	r10d, r9d
	cmp	r9d, 64
	jae	.LBB0_118
# %bb.117:
	xor	esi, esi
	jmp	.LBB0_123
.LBB0_213:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.214:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_216
# %bb.215:
	xor	esi, esi
	jmp	.LBB0_221
.LBB0_57:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.58:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_60
# %bb.59:
	xor	esi, esi
	jmp	.LBB0_65
.LBB0_136:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.137:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_139
# %bb.138:
	xor	esi, esi
	jmp	.LBB0_144
.LBB0_225:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.226:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_228
# %bb.227:
	xor	esi, esi
	jmp	.LBB0_233
.LBB0_69:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.70:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_72
# %bb.71:
	xor	esi, esi
	jmp	.LBB0_77
.LBB0_148:
	test	r9d, r9d
	jle	.LBB0_246
# %bb.149:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_151
# %bb.150:
	xor	esi, esi
	jmp	.LBB0_156
.LBB0_204:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_209
# %bb.205:
	and	al, dil
	jne	.LBB0_209
# %bb.206:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_207:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vpmulld	ymm0, ymm0, ymmword ptr [rdx + 4*rdi]
	vpmulld	ymm1, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vpmulld	ymm2, ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vpmulld	ymm3, ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_207
# %bb.208:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_209:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_211
	.p2align	4, 0x90
.LBB0_210:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rsi]
	imul	edi, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_210
.LBB0_211:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_212:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	imul	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rcx + 4*rsi + 4]
	imul	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rcx + 4*rsi + 8]
	imul	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rcx + 4*rsi + 12]
	imul	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_212
	jmp	.LBB0_246
.LBB0_48:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_53
# %bb.49:
	and	al, dil
	jne	.LBB0_53
# %bb.50:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_51:                               # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vpaddd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi]
	vpaddd	ymm1, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vpaddd	ymm2, ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vpaddd	ymm3, ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_51
# %bb.52:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_53:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_55
	.p2align	4, 0x90
.LBB0_54:                               # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rsi]
	add	edi, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_54
.LBB0_55:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_56:                               # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	add	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rcx + 4*rsi + 4]
	add	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rcx + 4*rsi + 8]
	add	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rcx + 4*rsi + 12]
	add	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_56
	jmp	.LBB0_246
.LBB0_127:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_132
# %bb.128:
	and	al, dil
	jne	.LBB0_132
# %bb.129:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_130:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vpsubd	ymm0, ymm0, ymmword ptr [rcx + 4*rdi]
	vpsubd	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vpsubd	ymm2, ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vpsubd	ymm3, ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_130
# %bb.131:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_132:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_134
	.p2align	4, 0x90
.LBB0_133:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rdx + 4*rsi]
	sub	edi, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_133
.LBB0_134:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_135:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	sub	eax, dword ptr [rcx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	sub	eax, dword ptr [rcx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	sub	eax, dword ptr [rcx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_135
	jmp	.LBB0_246
.LBB0_178:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	sil
	xor	edi, edi
	test	r9b, r11b
	jne	.LBB0_188
# %bb.179:
	and	al, sil
	jne	.LBB0_188
# %bb.180:
	mov	edi, r10d
	and	edi, -32
	lea	rsi, [rdi - 32]
	mov	rax, rsi
	shr	rax, 5
	add	rax, 1
	mov	r9d, eax
	and	r9d, 3
	cmp	rsi, 96
	jae	.LBB0_182
# %bb.181:
	xor	esi, esi
	jmp	.LBB0_184
.LBB0_195:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_200
# %bb.196:
	and	al, dil
	jne	.LBB0_200
# %bb.197:
	mov	esi, r10d
	and	esi, -64
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_198:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + 2*rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + 2*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + 2*rdi + 96]
	vpmullw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi]
	vpmullw	ymm1, ymm1, ymmword ptr [rdx + 2*rdi + 32]
	vpmullw	ymm2, ymm2, ymmword ptr [rdx + 2*rdi + 64]
	vpmullw	ymm3, ymm3, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm3
	add	rdi, 64
	cmp	rsi, rdi
	jne	.LBB0_198
# %bb.199:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_200:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_202
	.p2align	4, 0x90
.LBB0_201:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rsi]
	imul	di, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_201
.LBB0_202:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_203:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	imul	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rcx + 2*rsi + 2]
	imul	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rcx + 2*rsi + 4]
	imul	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rcx + 2*rsi + 6]
	imul	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_203
	jmp	.LBB0_246
.LBB0_39:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_44
# %bb.40:
	and	al, dil
	jne	.LBB0_44
# %bb.41:
	mov	esi, r10d
	and	esi, -64
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_42:                               # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + 2*rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + 2*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + 2*rdi + 96]
	vpaddw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi]
	vpaddw	ymm1, ymm1, ymmword ptr [rdx + 2*rdi + 32]
	vpaddw	ymm2, ymm2, ymmword ptr [rdx + 2*rdi + 64]
	vpaddw	ymm3, ymm3, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm3
	add	rdi, 64
	cmp	rsi, rdi
	jne	.LBB0_42
# %bb.43:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_44:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_46
	.p2align	4, 0x90
.LBB0_45:                               # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rsi]
	add	di, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_45
.LBB0_46:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_47:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	add	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rcx + 2*rsi + 2]
	add	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rcx + 2*rsi + 4]
	add	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rcx + 2*rsi + 6]
	add	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_47
	jmp	.LBB0_246
.LBB0_106:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_111
# %bb.107:
	and	al, dil
	jne	.LBB0_111
# %bb.108:
	mov	esi, r10d
	and	esi, -128
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_109:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rdx + rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + rdi + 96]
	vpsubb	ymm0, ymm0, ymmword ptr [rcx + rdi]
	vpsubb	ymm1, ymm1, ymmword ptr [rcx + rdi + 32]
	vpsubb	ymm2, ymm2, ymmword ptr [rcx + rdi + 64]
	vpsubb	ymm3, ymm3, ymmword ptr [rcx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm0
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm3
	sub	rdi, -128
	cmp	rsi, rdi
	jne	.LBB0_109
# %bb.110:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_111:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_113
	.p2align	4, 0x90
.LBB0_112:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_112
.LBB0_113:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_114:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	sub	al, byte ptr [rcx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	sub	al, byte ptr [rcx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	sub	al, byte ptr [rcx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], al
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_114
	jmp	.LBB0_246
.LBB0_118:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_123
# %bb.119:
	and	al, dil
	jne	.LBB0_123
# %bb.120:
	mov	esi, r10d
	and	esi, -64
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_121:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rdx + 2*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 2*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 2*rdi + 96]
	vpsubw	ymm0, ymm0, ymmword ptr [rcx + 2*rdi]
	vpsubw	ymm1, ymm1, ymmword ptr [rcx + 2*rdi + 32]
	vpsubw	ymm2, ymm2, ymmword ptr [rcx + 2*rdi + 64]
	vpsubw	ymm3, ymm3, ymmword ptr [rcx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm3
	add	rdi, 64
	cmp	rsi, rdi
	jne	.LBB0_121
# %bb.122:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_123:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_125
	.p2align	4, 0x90
.LBB0_124:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	sub	di, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_124
.LBB0_125:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_126:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	sub	ax, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	sub	ax, word ptr [rcx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	sub	ax, word ptr [rcx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	sub	ax, word ptr [rcx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_126
	jmp	.LBB0_246
.LBB0_216:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_221
# %bb.217:
	and	al, dil
	jne	.LBB0_221
# %bb.218:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_219:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rdi]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rdi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rdi + 64]
	vmovdqu	ymm7, ymmword ptr [rcx + 8*rdi + 96]
	vpsrlq	ymm8, ymm4, 32
	vpmuludq	ymm8, ymm8, ymm1
	vpsrlq	ymm9, ymm1, 32
	vpmuludq	ymm9, ymm9, ymm4
	vpaddq	ymm8, ymm9, ymm8
	vpsllq	ymm8, ymm8, 32
	vpmuludq	ymm1, ymm4, ymm1
	vpaddq	ymm1, ymm8, ymm1
	vpsrlq	ymm4, ymm5, 32
	vpmuludq	ymm4, ymm4, ymm2
	vpsrlq	ymm8, ymm2, 32
	vpmuludq	ymm8, ymm8, ymm5
	vpaddq	ymm4, ymm8, ymm4
	vpsllq	ymm4, ymm4, 32
	vpmuludq	ymm2, ymm5, ymm2
	vpaddq	ymm2, ymm2, ymm4
	vpsrlq	ymm4, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm3
	vpsrlq	ymm5, ymm3, 32
	vpmuludq	ymm5, ymm6, ymm5
	vpaddq	ymm4, ymm5, ymm4
	vpsllq	ymm4, ymm4, 32
	vpmuludq	ymm3, ymm6, ymm3
	vpaddq	ymm3, ymm3, ymm4
	vpsrlq	ymm4, ymm7, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpsrlq	ymm5, ymm0, 32
	vpmuludq	ymm5, ymm7, ymm5
	vpaddq	ymm4, ymm5, ymm4
	vpsllq	ymm4, ymm4, 32
	vpmuludq	ymm0, ymm7, ymm0
	vpaddq	ymm0, ymm0, ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_219
# %bb.220:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_221:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_223
	.p2align	4, 0x90
.LBB0_222:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rsi]
	imul	rdi, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_222
.LBB0_223:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_224:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rsi]
	imul	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, qword ptr [rcx + 8*rsi + 8]
	imul	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, qword ptr [rcx + 8*rsi + 16]
	imul	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, qword ptr [rcx + 8*rsi + 24]
	imul	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_224
	jmp	.LBB0_246
.LBB0_60:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_65
# %bb.61:
	and	al, dil
	jne	.LBB0_65
# %bb.62:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_63:                               # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + 8*rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + 8*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rdi + 96]
	vpaddq	ymm0, ymm0, ymmword ptr [rdx + 8*rdi]
	vpaddq	ymm1, ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vpaddq	ymm2, ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vpaddq	ymm3, ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm3
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_63
# %bb.64:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_65:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_67
	.p2align	4, 0x90
.LBB0_66:                               # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rsi]
	add	rdi, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_66
.LBB0_67:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_68:                               # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rsi]
	add	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, qword ptr [rcx + 8*rsi + 8]
	add	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, qword ptr [rcx + 8*rsi + 16]
	add	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, qword ptr [rcx + 8*rsi + 24]
	add	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_68
	jmp	.LBB0_246
.LBB0_139:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_144
# %bb.140:
	and	al, dil
	jne	.LBB0_144
# %bb.141:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_142:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vpsubq	ymm0, ymm0, ymmword ptr [rcx + 8*rdi]
	vpsubq	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vpsubq	ymm2, ymm2, ymmword ptr [rcx + 8*rdi + 64]
	vpsubq	ymm3, ymm3, ymmword ptr [rcx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm0
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm3
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_142
# %bb.143:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_144:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_146
	.p2align	4, 0x90
.LBB0_145:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rdx + 8*rsi]
	sub	rdi, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_145
.LBB0_146:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_147:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	sub	rax, qword ptr [rcx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	sub	rax, qword ptr [rcx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	sub	rax, qword ptr [rcx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_147
	jmp	.LBB0_246
.LBB0_27:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_32
# %bb.28:
	and	al, dil
	jne	.LBB0_32
# %bb.29:
	mov	esi, r10d
	and	esi, -128
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_30:                               # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm0, ymmword ptr [rcx + rdi]
	vmovdqu	ymm1, ymmword ptr [rcx + rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rcx + rdi + 96]
	vpaddb	ymm0, ymm0, ymmword ptr [rdx + rdi]
	vpaddb	ymm1, ymm1, ymmword ptr [rdx + rdi + 32]
	vpaddb	ymm2, ymm2, ymmword ptr [rdx + rdi + 64]
	vpaddb	ymm3, ymm3, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm0
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm3
	sub	rdi, -128
	cmp	rsi, rdi
	jne	.LBB0_30
# %bb.31:
	cmp	rsi, r10
	jne	.LBB0_32
	jmp	.LBB0_246
.LBB0_237:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_242
# %bb.238:
	and	al, dil
	jne	.LBB0_242
# %bb.239:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
.LBB0_240:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmulpd	ymm0, ymm0, ymmword ptr [rcx + 8*rdi]
	vmulpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vmulpd	ymm2, ymm2, ymmword ptr [rcx + 8*rdi + 64]
	vmulpd	ymm3, ymm3, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm0
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm3
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_240
# %bb.241:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_242:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_244
	.p2align	4, 0x90
.LBB0_243:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vmulsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_243
.LBB0_244:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_245:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vmulsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	vmulsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 8]
	vmovsd	qword ptr [r8 + 8*rsi + 8], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	vmulsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 16]
	vmovsd	qword ptr [r8 + 8*rsi + 16], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	vmulsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 24]
	vmovsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_245
	jmp	.LBB0_246
.LBB0_81:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_86
# %bb.82:
	and	al, dil
	jne	.LBB0_86
# %bb.83:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
.LBB0_84:                               # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vaddpd	ymm0, ymm0, ymmword ptr [rcx + 8*rdi]
	vaddpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vaddpd	ymm2, ymm2, ymmword ptr [rcx + 8*rdi + 64]
	vaddpd	ymm3, ymm3, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm0
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm3
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_84
# %bb.85:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_86:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_88
	.p2align	4, 0x90
.LBB0_87:                               # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vaddsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_87
.LBB0_88:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_89:                               # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vaddsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	vaddsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 8]
	vmovsd	qword ptr [r8 + 8*rsi + 8], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	vaddsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 16]
	vmovsd	qword ptr [r8 + 8*rsi + 16], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	vaddsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 24]
	vmovsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_89
	jmp	.LBB0_246
.LBB0_160:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_165
# %bb.161:
	and	al, dil
	jne	.LBB0_165
# %bb.162:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
.LBB0_163:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vsubpd	ymm0, ymm0, ymmword ptr [rcx + 8*rdi]
	vsubpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vsubpd	ymm2, ymm2, ymmword ptr [rcx + 8*rdi + 64]
	vsubpd	ymm3, ymm3, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm0
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm3
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB0_163
# %bb.164:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_165:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_167
	.p2align	4, 0x90
.LBB0_166:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vsubsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_166
.LBB0_167:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_168:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vsubsd	xmm0, xmm0, qword ptr [rcx + 8*rsi]
	vmovsd	qword ptr [r8 + 8*rsi], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	vsubsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 8]
	vmovsd	qword ptr [r8 + 8*rsi + 8], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	vsubsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 16]
	vmovsd	qword ptr [r8 + 8*rsi + 16], xmm0
	vmovsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	vsubsd	xmm0, xmm0, qword ptr [rcx + 8*rsi + 24]
	vmovsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_168
	jmp	.LBB0_246
.LBB0_228:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_233
# %bb.229:
	and	al, dil
	jne	.LBB0_233
# %bb.230:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
.LBB0_231:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmulps	ymm0, ymm0, ymmword ptr [rcx + 4*rdi]
	vmulps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vmulps	ymm2, ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vmulps	ymm3, ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm0
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_231
# %bb.232:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_233:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_235
	.p2align	4, 0x90
.LBB0_234:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vmulss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_234
.LBB0_235:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_236:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vmulss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	vmulss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 4]
	vmovss	dword ptr [r8 + 4*rsi + 4], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	vmulss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 8]
	vmovss	dword ptr [r8 + 4*rsi + 8], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	vmulss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 12]
	vmovss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_236
	jmp	.LBB0_246
.LBB0_72:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_77
# %bb.73:
	and	al, dil
	jne	.LBB0_77
# %bb.74:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
.LBB0_75:                               # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vaddps	ymm0, ymm0, ymmword ptr [rcx + 4*rdi]
	vaddps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vaddps	ymm2, ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vaddps	ymm3, ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm0
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_75
# %bb.76:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_77:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_79
	.p2align	4, 0x90
.LBB0_78:                               # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vaddss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_78
.LBB0_79:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_80:                               # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vaddss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	vaddss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 4]
	vmovss	dword ptr [r8 + 4*rsi + 4], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	vaddss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 8]
	vmovss	dword ptr [r8 + 4*rsi + 8], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	vaddss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 12]
	vmovss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_80
	jmp	.LBB0_246
.LBB0_151:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_156
# %bb.152:
	and	al, dil
	jne	.LBB0_156
# %bb.153:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
.LBB0_154:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vsubps	ymm0, ymm0, ymmword ptr [rcx + 4*rdi]
	vsubps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vsubps	ymm2, ymm2, ymmword ptr [rcx + 4*rdi + 64]
	vsubps	ymm3, ymm3, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm0
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB0_154
# %bb.155:
	cmp	rsi, r10
	je	.LBB0_246
.LBB0_156:
	mov	rdi, rsi
	not	rdi
	add	rdi, r10
	mov	rax, r10
	and	rax, 3
	je	.LBB0_158
	.p2align	4, 0x90
.LBB0_157:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_157
.LBB0_158:
	cmp	rdi, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_159:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm0, xmm0, dword ptr [rcx + 4*rsi]
	vmovss	dword ptr [r8 + 4*rsi], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 4]
	vmovss	dword ptr [r8 + 4*rsi + 4], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 8]
	vmovss	dword ptr [r8 + 4*rsi + 8], xmm0
	vmovss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm0, xmm0, dword ptr [rcx + 4*rsi + 12]
	vmovss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_159
	jmp	.LBB0_246
.LBB0_182:
	and	rax, -4
	neg	rax
	xor	esi, esi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_0] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
.LBB0_183:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + rsi]
	vmovdqu	ymm2, ymmword ptr [rcx + rsi]
	vpunpckhbw	ymm3, ymm1, ymm1        # ymm3 = ymm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpunpckhbw	ymm4, ymm2, ymm2        # ymm4 = ymm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpunpcklbw	ymm1, ymm1, ymm1        # ymm1 = ymm1[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpunpcklbw	ymm2, ymm2, ymm2        # ymm2 = ymm2[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm1, ymm2, ymm1
	vpand	ymm1, ymm1, ymm0
	vpackuswb	ymm1, ymm1, ymm3
	vmovdqu	ymmword ptr [r8 + rsi], ymm1
	vmovdqu	ymm1, ymmword ptr [rdx + rsi + 32]
	vmovdqu	ymm2, ymmword ptr [rcx + rsi + 32]
	vpunpckhbw	ymm3, ymm1, ymm1        # ymm3 = ymm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpunpckhbw	ymm4, ymm2, ymm2        # ymm4 = ymm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpunpcklbw	ymm1, ymm1, ymm1        # ymm1 = ymm1[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpunpcklbw	ymm2, ymm2, ymm2        # ymm2 = ymm2[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm1, ymm2, ymm1
	vpand	ymm1, ymm1, ymm0
	vpackuswb	ymm1, ymm1, ymm3
	vmovdqu	ymmword ptr [r8 + rsi + 32], ymm1
	vmovdqu	ymm1, ymmword ptr [rdx + rsi + 64]
	vmovdqu	ymm2, ymmword ptr [rcx + rsi + 64]
	vpunpckhbw	ymm3, ymm1, ymm1        # ymm3 = ymm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpunpckhbw	ymm4, ymm2, ymm2        # ymm4 = ymm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpunpcklbw	ymm1, ymm1, ymm1        # ymm1 = ymm1[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpunpcklbw	ymm2, ymm2, ymm2        # ymm2 = ymm2[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm1, ymm2, ymm1
	vpand	ymm1, ymm1, ymm0
	vpackuswb	ymm1, ymm1, ymm3
	vmovdqu	ymmword ptr [r8 + rsi + 64], ymm1
	vmovdqu	ymm1, ymmword ptr [rdx + rsi + 96]
	vmovdqu	ymm2, ymmword ptr [rcx + rsi + 96]
	vpunpckhbw	ymm3, ymm1, ymm1        # ymm3 = ymm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpunpckhbw	ymm4, ymm2, ymm2        # ymm4 = ymm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpunpcklbw	ymm1, ymm1, ymm1        # ymm1 = ymm1[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpunpcklbw	ymm2, ymm2, ymm2        # ymm2 = ymm2[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm1, ymm2, ymm1
	vpand	ymm1, ymm1, ymm0
	vpackuswb	ymm1, ymm1, ymm3
	vmovdqu	ymmword ptr [r8 + rsi + 96], ymm1
	sub	rsi, -128
	add	rax, 4
	jne	.LBB0_183
.LBB0_184:
	test	r9, r9
	je	.LBB0_187
# %bb.185:
	neg	r9
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_0] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
.LBB0_186:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + rsi]
	vmovdqu	ymm2, ymmword ptr [rcx + rsi]
	vpunpckhbw	ymm3, ymm1, ymm1        # ymm3 = ymm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpunpckhbw	ymm4, ymm2, ymm2        # ymm4 = ymm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpunpcklbw	ymm1, ymm1, ymm1        # ymm1 = ymm1[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpunpcklbw	ymm2, ymm2, ymm2        # ymm2 = ymm2[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm1, ymm2, ymm1
	vpand	ymm1, ymm1, ymm0
	vpackuswb	ymm1, ymm1, ymm3
	vmovdqu	ymmword ptr [r8 + rsi], ymm1
	add	rsi, 32
	inc	r9
	jne	.LBB0_186
.LBB0_187:
	cmp	rdi, r10
	je	.LBB0_246
.LBB0_188:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB0_190
	.p2align	4, 0x90
.LBB0_189:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	byte ptr [rdx + rdi]
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB0_189
.LBB0_190:
	cmp	r9, 3
	jb	.LBB0_246
	.p2align	4, 0x90
.LBB0_191:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	byte ptr [rdx + rdi]
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rcx + rdi + 1]
	mul	byte ptr [rdx + rdi + 1]
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rcx + rdi + 2]
	mul	byte ptr [rdx + rdi + 2]
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rcx + rdi + 3]
	mul	byte ptr [rdx + rdi + 3]
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB0_191
.LBB0_246:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end0:
	.size	arithmetic_binary_avx2, .Lfunc_end0-arithmetic_binary_avx2
                                        # -- End function
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5                               # -- Begin function arithmetic_arr_scalar_avx2
.LCPI1_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_arr_scalar_avx2
	.p2align	4, 0x90
	.type	arithmetic_arr_scalar_avx2,@function
arithmetic_arr_scalar_avx2:             # @arithmetic_arr_scalar_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB1_332
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB1_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB1_18
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB1_332
# %bb.4:
	cmp	edi, 7
	jg	.LBB1_25
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_43
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_46
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_332
# %bb.8:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.9:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_10
# %bb.79:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_133
# %bb.80:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_133
.LBB1_10:
	xor	esi, esi
.LBB1_200:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_202
	.p2align	4, 0x90
.LBB1_201:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_201
.LBB1_202:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_203:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_203
	jmp	.LBB1_332
.LBB1_11:
	cmp	edi, 7
	jg	.LBB1_31
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_49
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_52
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_332
# %bb.15:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.16:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_17
# %bb.82:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_136
# %bb.83:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_136
.LBB1_17:
	xor	esi, esi
.LBB1_272:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_274
	.p2align	4, 0x90
.LBB1_273:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_273
.LBB1_274:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_275:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_275
	jmp	.LBB1_332
.LBB1_18:
	cmp	edi, 7
	jg	.LBB1_37
# %bb.19:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_55
# %bb.20:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_58
# %bb.21:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_332
# %bb.22:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.23:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_24
# %bb.85:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_139
# %bb.86:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_139
.LBB1_24:
	xor	esi, esi
.LBB1_208:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_210
	.p2align	4, 0x90
.LBB1_209:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_209
.LBB1_210:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_211:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_211
	jmp	.LBB1_332
.LBB1_25:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_61
# %bb.26:
	cmp	edi, 11
	je	.LBB1_70
# %bb.27:
	cmp	edi, 12
	jne	.LBB1_332
# %bb.28:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.29:
	vmovsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB1_30
# %bb.115:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_168
# %bb.116:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_168
.LBB1_30:
	xor	ecx, ecx
.LBB1_288:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_290
	.p2align	4, 0x90
.LBB1_289:                              # =>This Inner Loop Header: Depth=1
	vmulsd	xmm1, xmm0, qword ptr [rdx + 8*rcx]
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_289
.LBB1_290:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_291:                              # =>This Inner Loop Header: Depth=1
	vmulsd	xmm1, xmm0, qword ptr [rdx + 8*rcx]
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 8]
	vmovsd	qword ptr [r8 + 8*rcx + 8], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 16]
	vmovsd	qword ptr [r8 + 8*rcx + 16], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 24]
	vmovsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_291
	jmp	.LBB1_332
.LBB1_31:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_64
# %bb.32:
	cmp	edi, 11
	je	.LBB1_73
# %bb.33:
	cmp	edi, 12
	jne	.LBB1_332
# %bb.34:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.35:
	vmovsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB1_36
# %bb.118:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_171
# %bb.119:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_171
.LBB1_36:
	xor	ecx, ecx
.LBB1_296:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_298
	.p2align	4, 0x90
.LBB1_297:                              # =>This Inner Loop Header: Depth=1
	vaddsd	xmm1, xmm0, qword ptr [rdx + 8*rcx]
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_297
.LBB1_298:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_299:                              # =>This Inner Loop Header: Depth=1
	vaddsd	xmm1, xmm0, qword ptr [rdx + 8*rcx]
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 8]
	vmovsd	qword ptr [r8 + 8*rcx + 8], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 16]
	vmovsd	qword ptr [r8 + 8*rcx + 16], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rdx + 8*rcx + 24]
	vmovsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_299
	jmp	.LBB1_332
.LBB1_37:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_67
# %bb.38:
	cmp	edi, 11
	je	.LBB1_76
# %bb.39:
	cmp	edi, 12
	jne	.LBB1_332
# %bb.40:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.41:
	vmovsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB1_42
# %bb.121:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_174
# %bb.122:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_174
.LBB1_42:
	xor	ecx, ecx
.LBB1_304:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_306
	.p2align	4, 0x90
.LBB1_305:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	vsubsd	xmm1, xmm1, xmm0
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_305
.LBB1_306:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_307:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	vsubsd	xmm1, xmm1, xmm0
	vmovsd	qword ptr [r8 + 8*rcx], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rcx + 8] # xmm1 = mem[0],zero
	vsubsd	xmm1, xmm1, xmm0
	vmovsd	qword ptr [r8 + 8*rcx + 8], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rcx + 16] # xmm1 = mem[0],zero
	vsubsd	xmm1, xmm1, xmm0
	vmovsd	qword ptr [r8 + 8*rcx + 16], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rcx + 24] # xmm1 = mem[0],zero
	vsubsd	xmm1, xmm1, xmm0
	vmovsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_307
	jmp	.LBB1_332
.LBB1_43:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.44:
	mov	cl, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_45
# %bb.88:
	lea	rax, [rdx + r10]
	cmp	rax, r8
	jbe	.LBB1_142
# %bb.89:
	lea	rax, [r8 + r10]
	cmp	rax, rdx
	jbe	.LBB1_142
.LBB1_45:
	xor	edi, edi
.LBB1_192:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB1_194
	.p2align	4, 0x90
.LBB1_193:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rdi]
	mul	cl
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB1_193
.LBB1_194:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_195:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rdi]
	mul	cl
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rdx + rdi + 1]
	mul	cl
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rdx + rdi + 2]
	mul	cl
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rdx + rdi + 3]
	mul	cl
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB1_195
	jmp	.LBB1_332
.LBB1_46:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.47:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_48
# %bb.91:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_144
# %bb.92:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_144
.LBB1_48:
	xor	esi, esi
.LBB1_216:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rcx, r10
	and	rcx, 3
	je	.LBB1_218
	.p2align	4, 0x90
.LBB1_217:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	imul	di, ax
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rcx, -1
	jne	.LBB1_217
.LBB1_218:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_219:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_219
	jmp	.LBB1_332
.LBB1_49:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.50:
	mov	al, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 128
	jb	.LBB1_51
# %bb.94:
	lea	rcx, [rdx + r10]
	cmp	rcx, r8
	jbe	.LBB1_147
# %bb.95:
	lea	rcx, [r8 + r10]
	cmp	rcx, rdx
	jbe	.LBB1_147
.LBB1_51:
	xor	esi, esi
.LBB1_280:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_282
	.p2align	4, 0x90
.LBB1_281:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	add	cl, al
	mov	byte ptr [r8 + rsi], cl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_281
.LBB1_282:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_283:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	add	cl, al
	mov	byte ptr [r8 + rsi], cl
	movzx	ecx, byte ptr [rdx + rsi + 1]
	add	cl, al
	mov	byte ptr [r8 + rsi + 1], cl
	movzx	ecx, byte ptr [rdx + rsi + 2]
	add	cl, al
	mov	byte ptr [r8 + rsi + 2], cl
	movzx	ecx, byte ptr [rdx + rsi + 3]
	add	cl, al
	mov	byte ptr [r8 + rsi + 3], cl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_283
	jmp	.LBB1_332
.LBB1_52:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.53:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_54
# %bb.97:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_150
# %bb.98:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_150
.LBB1_54:
	xor	esi, esi
.LBB1_224:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rcx, r10
	and	rcx, 3
	je	.LBB1_226
	.p2align	4, 0x90
.LBB1_225:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	add	di, ax
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rcx, -1
	jne	.LBB1_225
.LBB1_226:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_227:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_227
	jmp	.LBB1_332
.LBB1_55:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.56:
	mov	al, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 128
	jb	.LBB1_57
# %bb.100:
	lea	rcx, [rdx + r10]
	cmp	rcx, r8
	jbe	.LBB1_153
# %bb.101:
	lea	rcx, [r8 + r10]
	cmp	rcx, rdx
	jbe	.LBB1_153
.LBB1_57:
	xor	esi, esi
.LBB1_232:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_234
	.p2align	4, 0x90
.LBB1_233:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	sub	cl, al
	mov	byte ptr [r8 + rsi], cl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_233
.LBB1_234:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_235:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	sub	cl, al
	mov	byte ptr [r8 + rsi], cl
	movzx	ecx, byte ptr [rdx + rsi + 1]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 1], cl
	movzx	ecx, byte ptr [rdx + rsi + 2]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 2], cl
	movzx	ecx, byte ptr [rdx + rsi + 3]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 3], cl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_235
	jmp	.LBB1_332
.LBB1_58:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.59:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_60
# %bb.103:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_156
# %bb.104:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_156
.LBB1_60:
	xor	esi, esi
.LBB1_240:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rcx, r10
	and	rcx, 3
	je	.LBB1_242
	.p2align	4, 0x90
.LBB1_241:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	sub	edi, eax
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rcx, -1
	jne	.LBB1_241
.LBB1_242:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_243:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_243
	jmp	.LBB1_332
.LBB1_61:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.62:
	mov	rax, qword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_63
# %bb.106:
	lea	rcx, [rdx + 8*r10]
	cmp	rcx, r8
	jbe	.LBB1_159
# %bb.107:
	lea	rcx, [r8 + 8*r10]
	cmp	rcx, rdx
	jbe	.LBB1_159
.LBB1_63:
	xor	esi, esi
.LBB1_248:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_250
	.p2align	4, 0x90
.LBB1_249:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_249
.LBB1_250:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_251:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 8]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 16]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 24]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rcx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_251
	jmp	.LBB1_332
.LBB1_64:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.65:
	mov	rax, qword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_66
# %bb.109:
	lea	rcx, [rdx + 8*r10]
	cmp	rcx, r8
	jbe	.LBB1_162
# %bb.110:
	lea	rcx, [r8 + 8*r10]
	cmp	rcx, rdx
	jbe	.LBB1_162
.LBB1_66:
	xor	esi, esi
.LBB1_256:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_258
	.p2align	4, 0x90
.LBB1_257:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_257
.LBB1_258:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_259:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 8]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 16]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 24]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rcx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_259
	jmp	.LBB1_332
.LBB1_67:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.68:
	mov	rax, qword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_69
# %bb.112:
	lea	rcx, [rdx + 8*r10]
	cmp	rcx, r8
	jbe	.LBB1_165
# %bb.113:
	lea	rcx, [r8 + 8*r10]
	cmp	rcx, rdx
	jbe	.LBB1_165
.LBB1_69:
	xor	esi, esi
.LBB1_264:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_266
	.p2align	4, 0x90
.LBB1_265:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_265
.LBB1_266:
	cmp	r9, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_267:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 8]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 16]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 24]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rcx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_267
	jmp	.LBB1_332
.LBB1_70:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.71:
	vmovss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB1_72
# %bb.124:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_177
# %bb.125:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_177
.LBB1_72:
	xor	ecx, ecx
.LBB1_312:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_314
	.p2align	4, 0x90
.LBB1_313:                              # =>This Inner Loop Header: Depth=1
	vmulss	xmm1, xmm0, dword ptr [rdx + 4*rcx]
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_313
.LBB1_314:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_315:                              # =>This Inner Loop Header: Depth=1
	vmulss	xmm1, xmm0, dword ptr [rdx + 4*rcx]
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	vmulss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 4]
	vmovss	dword ptr [r8 + 4*rcx + 4], xmm1
	vmulss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 8]
	vmovss	dword ptr [r8 + 4*rcx + 8], xmm1
	vmulss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 12]
	vmovss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_315
	jmp	.LBB1_332
.LBB1_73:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.74:
	vmovss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB1_75
# %bb.127:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_180
# %bb.128:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_180
.LBB1_75:
	xor	ecx, ecx
.LBB1_320:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_322
	.p2align	4, 0x90
.LBB1_321:                              # =>This Inner Loop Header: Depth=1
	vaddss	xmm1, xmm0, dword ptr [rdx + 4*rcx]
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_321
.LBB1_322:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_323:                              # =>This Inner Loop Header: Depth=1
	vaddss	xmm1, xmm0, dword ptr [rdx + 4*rcx]
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	vaddss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 4]
	vmovss	dword ptr [r8 + 4*rcx + 4], xmm1
	vaddss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 8]
	vmovss	dword ptr [r8 + 4*rcx + 8], xmm1
	vaddss	xmm1, xmm0, dword ptr [rdx + 4*rcx + 12]
	vmovss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_323
	jmp	.LBB1_332
.LBB1_76:
	test	r9d, r9d
	jle	.LBB1_332
# %bb.77:
	vmovss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB1_78
# %bb.130:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_183
# %bb.131:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_183
.LBB1_78:
	xor	ecx, ecx
.LBB1_328:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_330
	.p2align	4, 0x90
.LBB1_329:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm1, xmm1, xmm0
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_329
.LBB1_330:
	cmp	rsi, 3
	jb	.LBB1_332
	.p2align	4, 0x90
.LBB1_331:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm1, xmm1, xmm0
	vmovss	dword ptr [r8 + 4*rcx], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rcx + 4] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm1, xmm1, xmm0
	vmovss	dword ptr [r8 + 4*rcx + 4], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rcx + 8] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm1, xmm1, xmm0
	vmovss	dword ptr [r8 + 4*rcx + 8], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rcx + 12] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm1, xmm1, xmm0
	vmovss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_331
	jmp	.LBB1_332
.LBB1_133:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastd	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_196
# %bb.134:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_135:                              # =>This Inner Loop Header: Depth=1
	vpmulld	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpmulld	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpmulld	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpmulld	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vpmulld	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vpmulld	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vpmulld	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vpmulld	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_135
	jmp	.LBB1_197
.LBB1_136:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastd	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_268
# %bb.137:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_138:                              # =>This Inner Loop Header: Depth=1
	vpaddd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpaddd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpaddd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpaddd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vpaddd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vpaddd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vpaddd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vpaddd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_138
	jmp	.LBB1_269
.LBB1_139:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastd	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_204
# %bb.140:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_141:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpsubd	ymm1, ymm1, ymm0
	vpsubd	ymm2, ymm2, ymm0
	vpsubd	ymm3, ymm3, ymm0
	vpsubd	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 128]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 160]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 192]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 224]
	vpsubd	ymm1, ymm1, ymm0
	vpsubd	ymm2, ymm2, ymm0
	vpsubd	ymm3, ymm3, ymm0
	vpsubd	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_141
	jmp	.LBB1_205
.LBB1_142:
	mov	edi, r10d
	and	edi, -32
	vmovd	xmm0, ecx
	vpbroadcastb	ymm0, xmm0
	lea	rsi, [rdi - 32]
	mov	rax, rsi
	shr	rax, 5
	add	rax, 1
	mov	r9d, eax
	and	r9d, 3
	cmp	rsi, 96
	jae	.LBB1_186
# %bb.143:
	xor	esi, esi
	jmp	.LBB1_188
.LBB1_144:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_212
# %bb.145:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_146:                              # =>This Inner Loop Header: Depth=1
	vpmullw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpmullw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vpmullw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vpmullw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_146
	jmp	.LBB1_213
.LBB1_147:
	mov	esi, r10d
	and	esi, -128
	vmovd	xmm0, eax
	vpbroadcastb	ymm0, xmm0
	lea	rcx, [rsi - 128]
	mov	r9, rcx
	shr	r9, 7
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_276
# %bb.148:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_149:                              # =>This Inner Loop Header: Depth=1
	vpaddb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpaddb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpaddb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpaddb	ymm4, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm4
	vpaddb	ymm1, ymm0, ymmword ptr [rdx + rdi + 128]
	vpaddb	ymm2, ymm0, ymmword ptr [rdx + rdi + 160]
	vpaddb	ymm3, ymm0, ymmword ptr [rdx + rdi + 192]
	vpaddb	ymm4, ymm0, ymmword ptr [rdx + rdi + 224]
	vmovdqu	ymmword ptr [r8 + rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 224], ymm4
	add	rdi, 256
	add	rcx, 2
	jne	.LBB1_149
	jmp	.LBB1_277
.LBB1_150:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_220
# %bb.151:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_152:                              # =>This Inner Loop Header: Depth=1
	vpaddw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpaddw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vpaddw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vpaddw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_152
	jmp	.LBB1_221
.LBB1_153:
	mov	esi, r10d
	and	esi, -128
	vmovd	xmm0, eax
	vpbroadcastb	ymm0, xmm0
	lea	rcx, [rsi - 128]
	mov	r9, rcx
	shr	r9, 7
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_228
# %bb.154:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_155:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + rdi + 96]
	vpsubb	ymm1, ymm1, ymm0
	vpsubb	ymm2, ymm2, ymm0
	vpsubb	ymm3, ymm3, ymm0
	vpsubb	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm4
	vmovdqu	ymm1, ymmword ptr [rdx + rdi + 128]
	vmovdqu	ymm2, ymmword ptr [rdx + rdi + 160]
	vmovdqu	ymm3, ymmword ptr [rdx + rdi + 192]
	vmovdqu	ymm4, ymmword ptr [rdx + rdi + 224]
	vpsubb	ymm1, ymm1, ymm0
	vpsubb	ymm2, ymm2, ymm0
	vpsubb	ymm3, ymm3, ymm0
	vpsubb	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 224], ymm4
	add	rdi, 256
	add	rcx, 2
	jne	.LBB1_155
	jmp	.LBB1_229
.LBB1_156:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_236
# %bb.157:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_158:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 2*rdi + 32]
	vpsubw	ymm1, ymm1, ymm0
	vpsubw	ymm2, ymm2, ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rdi + 64]
	vmovdqu	ymm2, ymmword ptr [rdx + 2*rdi + 96]
	vpsubw	ymm1, ymm1, ymm0
	vpsubw	ymm2, ymm2, ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_158
	jmp	.LBB1_237
.LBB1_159:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, rax
	vpbroadcastq	ymm0, xmm0
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	vpsrlq	ymm1, ymm0, 32
	test	rcx, rcx
	je	.LBB1_244
# %bb.160:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_161:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 96]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm6, ymm5, ymm1
	vpsrlq	ymm7, ymm5, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm5, ymm5, ymm0
	vpaddq	ymm5, ymm5, ymm6
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 128]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 160]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 192]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 224]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm6, ymm5, ymm1
	vpsrlq	ymm7, ymm5, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm5, ymm5, ymm0
	vpaddq	ymm5, ymm5, ymm6
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_161
	jmp	.LBB1_245
.LBB1_162:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, rax
	vpbroadcastq	ymm0, xmm0
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_252
# %bb.163:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_164:                              # =>This Inner Loop Header: Depth=1
	vpaddq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpaddq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpaddq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpaddq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm4
	vpaddq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vpaddq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vpaddq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vpaddq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_164
	jmp	.LBB1_253
.LBB1_165:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, rax
	vpbroadcastq	ymm0, xmm0
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_260
# %bb.166:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_167:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 96]
	vpsubq	ymm1, ymm1, ymm0
	vpsubq	ymm2, ymm2, ymm0
	vpsubq	ymm3, ymm3, ymm0
	vpsubq	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm4
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi + 128]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 160]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 192]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 224]
	vpsubq	ymm1, ymm1, ymm0
	vpsubq	ymm2, ymm2, ymm0
	vpsubq	ymm3, ymm3, ymm0
	vpsubq	ymm4, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_167
	jmp	.LBB1_261
.LBB1_168:
	mov	ecx, eax
	and	ecx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rcx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_284
# %bb.169:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_170:                              # =>This Inner Loop Header: Depth=1
	vmulpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi]
	vmulpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmulpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 64]
	vmulpd	ymm5, ymm1, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vmulpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi + 128]
	vmulpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vmulpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 192]
	vmulpd	ymm5, ymm1, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rsi, 2
	jne	.LBB1_170
	jmp	.LBB1_285
.LBB1_171:
	mov	ecx, eax
	and	ecx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rcx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_292
# %bb.172:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_173:                              # =>This Inner Loop Header: Depth=1
	vaddpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi]
	vaddpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vaddpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 64]
	vaddpd	ymm5, ymm1, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vaddpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi + 128]
	vaddpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vaddpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 192]
	vaddpd	ymm5, ymm1, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rsi, 2
	jne	.LBB1_173
	jmp	.LBB1_293
.LBB1_174:
	mov	ecx, eax
	and	ecx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rcx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_300
# %bb.175:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
.LBB1_176:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm2, ymmword ptr [rdx + 8*rsi]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rsi + 32]
	vmovupd	ymm4, ymmword ptr [rdx + 8*rsi + 64]
	vmovupd	ymm5, ymmword ptr [rdx + 8*rsi + 96]
	vsubpd	ymm2, ymm2, ymm1
	vsubpd	ymm3, ymm3, ymm1
	vsubpd	ymm4, ymm4, ymm1
	vsubpd	ymm5, ymm5, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm5
	vmovupd	ymm2, ymmword ptr [rdx + 8*rsi + 128]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rsi + 160]
	vmovupd	ymm4, ymmword ptr [rdx + 8*rsi + 192]
	vmovupd	ymm5, ymmword ptr [rdx + 8*rsi + 224]
	vsubpd	ymm2, ymm2, ymm1
	vsubpd	ymm3, ymm3, ymm1
	vsubpd	ymm4, ymm4, ymm1
	vsubpd	ymm5, ymm5, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rsi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 224], ymm5
	add	rsi, 32
	add	rdi, 2
	jne	.LBB1_176
	jmp	.LBB1_301
.LBB1_177:
	mov	ecx, eax
	and	ecx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rcx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_308
# %bb.178:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_179:                              # =>This Inner Loop Header: Depth=1
	vmulps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi]
	vmulps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmulps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 64]
	vmulps	ymm5, ymm1, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm5
	vmulps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi + 128]
	vmulps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vmulps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 192]
	vmulps	ymm5, ymm1, ymmword ptr [rdx + 4*rdi + 224]
	vmovups	ymmword ptr [r8 + 4*rdi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 224], ymm5
	add	rdi, 64
	add	rsi, 2
	jne	.LBB1_179
	jmp	.LBB1_309
.LBB1_180:
	mov	ecx, eax
	and	ecx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rcx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_316
# %bb.181:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_182:                              # =>This Inner Loop Header: Depth=1
	vaddps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi]
	vaddps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vaddps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 64]
	vaddps	ymm5, ymm1, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm5
	vaddps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi + 128]
	vaddps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vaddps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 192]
	vaddps	ymm5, ymm1, ymmword ptr [rdx + 4*rdi + 224]
	vmovups	ymmword ptr [r8 + 4*rdi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 224], ymm5
	add	rdi, 64
	add	rsi, 2
	jne	.LBB1_182
	jmp	.LBB1_317
.LBB1_183:
	mov	ecx, eax
	and	ecx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rcx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_324
# %bb.184:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
.LBB1_185:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rdx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rdx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rdx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rdx + 4*rsi + 96]
	vsubps	ymm2, ymm2, ymm1
	vsubps	ymm3, ymm3, ymm1
	vsubps	ymm4, ymm4, ymm1
	vsubps	ymm5, ymm5, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm2
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm5
	vmovups	ymm2, ymmword ptr [rdx + 4*rsi + 128]
	vmovups	ymm3, ymmword ptr [rdx + 4*rsi + 160]
	vmovups	ymm4, ymmword ptr [rdx + 4*rsi + 192]
	vmovups	ymm5, ymmword ptr [rdx + 4*rsi + 224]
	vsubps	ymm2, ymm2, ymm1
	vsubps	ymm3, ymm3, ymm1
	vsubps	ymm4, ymm4, ymm1
	vsubps	ymm5, ymm5, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rsi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 224], ymm5
	add	rsi, 64
	add	rdi, 2
	jne	.LBB1_185
	jmp	.LBB1_325
.LBB1_186:
	and	rax, -4
	neg	rax
	xor	esi, esi
	vpunpckhbw	ymm1, ymm0, ymm0        # ymm1 = ymm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI1_0] # ymm2 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpunpcklbw	ymm3, ymm0, ymm0        # ymm3 = ymm0[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
.LBB1_187:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rdx + rsi]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi], ymm4
	vmovdqu	ymm4, ymmword ptr [rdx + rsi + 32]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 32], ymm4
	vmovdqu	ymm4, ymmword ptr [rdx + rsi + 64]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 64], ymm4
	vmovdqu	ymm4, ymmword ptr [rdx + rsi + 96]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 96], ymm4
	sub	rsi, -128
	add	rax, 4
	jne	.LBB1_187
.LBB1_188:
	test	r9, r9
	je	.LBB1_191
# %bb.189:
	neg	r9
	vpunpckhbw	ymm1, ymm0, ymm0        # ymm1 = ymm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI1_0] # ymm2 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpunpcklbw	ymm0, ymm0, ymm0        # ymm0 = ymm0[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
.LBB1_190:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + rsi]
	vpunpckhbw	ymm4, ymm3, ymm3        # ymm4 = ymm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm4, ymm4, ymm1
	vpand	ymm4, ymm4, ymm2
	vpunpcklbw	ymm3, ymm3, ymm3        # ymm3 = ymm3[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm3, ymm3, ymm0
	vpand	ymm3, ymm3, ymm2
	vpackuswb	ymm3, ymm3, ymm4
	vmovdqu	ymmword ptr [r8 + rsi], ymm3
	add	rsi, 32
	inc	r9
	jne	.LBB1_190
.LBB1_191:
	cmp	rdi, r10
	je	.LBB1_332
	jmp	.LBB1_192
.LBB1_196:
	xor	edi, edi
.LBB1_197:
	test	r9b, 1
	je	.LBB1_199
# %bb.198:
	vpmulld	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpmulld	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpmulld	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpmulld	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB1_199:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_200
.LBB1_204:
	xor	edi, edi
.LBB1_205:
	test	r9b, 1
	je	.LBB1_207
# %bb.206:
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpsubd	ymm1, ymm1, ymm0
	vpsubd	ymm2, ymm2, ymm0
	vpsubd	ymm3, ymm3, ymm0
	vpsubd	ymm0, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB1_207:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_208
.LBB1_212:
	xor	edi, edi
.LBB1_213:
	test	r9b, 1
	je	.LBB1_215
# %bb.214:
	vpmullw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpmullw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB1_215:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_216
.LBB1_220:
	xor	edi, edi
.LBB1_221:
	test	r9b, 1
	je	.LBB1_223
# %bb.222:
	vpaddw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpaddw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB1_223:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_224
.LBB1_228:
	xor	edi, edi
.LBB1_229:
	test	r9b, 1
	je	.LBB1_231
# %bb.230:
	vmovdqu	ymm1, ymmword ptr [rdx + rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + rdi + 96]
	vpsubb	ymm1, ymm1, ymm0
	vpsubb	ymm2, ymm2, ymm0
	vpsubb	ymm3, ymm3, ymm0
	vpsubb	ymm0, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm0
.LBB1_231:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_232
.LBB1_236:
	xor	edi, edi
.LBB1_237:
	test	r9b, 1
	je	.LBB1_239
# %bb.238:
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 2*rdi + 32]
	vpsubw	ymm1, ymm1, ymm0
	vpsubw	ymm0, ymm2, ymm0
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB1_239:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_240
.LBB1_244:
	xor	edi, edi
.LBB1_245:
	test	r9b, 1
	je	.LBB1_247
# %bb.246:
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 96]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm1, ymm5, ymm1
	vpsrlq	ymm6, ymm5, 32
	vpmuludq	ymm6, ymm6, ymm0
	vpaddq	ymm1, ymm1, ymm6
	vpsllq	ymm1, ymm1, 32
	vpmuludq	ymm0, ymm5, ymm0
	vpaddq	ymm0, ymm0, ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB1_247:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_248
.LBB1_252:
	xor	edi, edi
.LBB1_253:
	test	r9b, 1
	je	.LBB1_255
# %bb.254:
	vpaddq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpaddq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpaddq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpaddq	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB1_255:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_256
.LBB1_260:
	xor	edi, edi
.LBB1_261:
	test	r9b, 1
	je	.LBB1_263
# %bb.262:
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 96]
	vpsubq	ymm1, ymm1, ymm0
	vpsubq	ymm2, ymm2, ymm0
	vpsubq	ymm3, ymm3, ymm0
	vpsubq	ymm0, ymm4, ymm0
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB1_263:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_264
.LBB1_268:
	xor	edi, edi
.LBB1_269:
	test	r9b, 1
	je	.LBB1_271
# %bb.270:
	vpaddd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpaddd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpaddd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpaddd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB1_271:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_272
.LBB1_276:
	xor	edi, edi
.LBB1_277:
	test	r9b, 1
	je	.LBB1_279
# %bb.278:
	vpaddb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpaddb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpaddb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpaddb	ymm0, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm0
.LBB1_279:
	cmp	rsi, r10
	je	.LBB1_332
	jmp	.LBB1_280
.LBB1_284:
	xor	edi, edi
.LBB1_285:
	test	r9b, 1
	je	.LBB1_287
# %bb.286:
	vmulpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi]
	vmulpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmulpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 64]
	vmulpd	ymm1, ymm1, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm1
.LBB1_287:
	cmp	rcx, rax
	je	.LBB1_332
	jmp	.LBB1_288
.LBB1_292:
	xor	edi, edi
.LBB1_293:
	test	r9b, 1
	je	.LBB1_295
# %bb.294:
	vaddpd	ymm2, ymm1, ymmword ptr [rdx + 8*rdi]
	vaddpd	ymm3, ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vaddpd	ymm4, ymm1, ymmword ptr [rdx + 8*rdi + 64]
	vaddpd	ymm1, ymm1, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm1
.LBB1_295:
	cmp	rcx, rax
	je	.LBB1_332
	jmp	.LBB1_296
.LBB1_300:
	xor	esi, esi
.LBB1_301:
	test	r9b, 1
	je	.LBB1_303
# %bb.302:
	vmovupd	ymm2, ymmword ptr [rdx + 8*rsi]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rsi + 32]
	vmovupd	ymm4, ymmword ptr [rdx + 8*rsi + 64]
	vmovupd	ymm5, ymmword ptr [rdx + 8*rsi + 96]
	vsubpd	ymm2, ymm2, ymm1
	vsubpd	ymm3, ymm3, ymm1
	vsubpd	ymm4, ymm4, ymm1
	vsubpd	ymm1, ymm5, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
.LBB1_303:
	cmp	rcx, rax
	je	.LBB1_332
	jmp	.LBB1_304
.LBB1_308:
	xor	edi, edi
.LBB1_309:
	test	r9b, 1
	je	.LBB1_311
# %bb.310:
	vmulps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi]
	vmulps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmulps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 64]
	vmulps	ymm1, ymm1, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm1
.LBB1_311:
	cmp	rcx, rax
	je	.LBB1_332
	jmp	.LBB1_312
.LBB1_316:
	xor	edi, edi
.LBB1_317:
	test	r9b, 1
	je	.LBB1_319
# %bb.318:
	vaddps	ymm2, ymm1, ymmword ptr [rdx + 4*rdi]
	vaddps	ymm3, ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vaddps	ymm4, ymm1, ymmword ptr [rdx + 4*rdi + 64]
	vaddps	ymm1, ymm1, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm1
.LBB1_319:
	cmp	rcx, rax
	je	.LBB1_332
	jmp	.LBB1_320
.LBB1_324:
	xor	esi, esi
.LBB1_325:
	test	r9b, 1
	je	.LBB1_327
# %bb.326:
	vmovups	ymm2, ymmword ptr [rdx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rdx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rdx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rdx + 4*rsi + 96]
	vsubps	ymm2, ymm2, ymm1
	vsubps	ymm3, ymm3, ymm1
	vsubps	ymm4, ymm4, ymm1
	vsubps	ymm1, ymm5, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm2
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm1
.LBB1_327:
	cmp	rcx, rax
	jne	.LBB1_328
.LBB1_332:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end1:
	.size	arithmetic_arr_scalar_avx2, .Lfunc_end1-arithmetic_arr_scalar_avx2
                                        # -- End function
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5                               # -- Begin function arithmetic_scalar_arr_avx2
.LCPI2_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_scalar_arr_avx2
	.p2align	4, 0x90
	.type	arithmetic_scalar_arr_avx2,@function
arithmetic_scalar_arr_avx2:             # @arithmetic_scalar_arr_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB2_332
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB2_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB2_18
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB2_332
# %bb.4:
	cmp	edi, 7
	jg	.LBB2_25
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_43
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_46
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_332
# %bb.8:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.9:
	mov	eax, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_10
# %bb.79:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_133
# %bb.80:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_133
.LBB2_10:
	xor	esi, esi
.LBB2_200:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_202
	.p2align	4, 0x90
.LBB2_201:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_201
.LBB2_202:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_203:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	mov	edx, dword ptr [rcx + 4*rsi + 4]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 4], edx
	mov	edx, dword ptr [rcx + 4*rsi + 8]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 8], edx
	mov	edx, dword ptr [rcx + 4*rsi + 12]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 12], edx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_203
	jmp	.LBB2_332
.LBB2_11:
	cmp	edi, 7
	jg	.LBB2_31
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_49
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_52
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_332
# %bb.15:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.16:
	mov	eax, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_17
# %bb.82:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_136
# %bb.83:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_136
.LBB2_17:
	xor	esi, esi
.LBB2_272:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_274
	.p2align	4, 0x90
.LBB2_273:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_273
.LBB2_274:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_275:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	mov	edx, dword ptr [rcx + 4*rsi + 4]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 4], edx
	mov	edx, dword ptr [rcx + 4*rsi + 8]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 8], edx
	mov	edx, dword ptr [rcx + 4*rsi + 12]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 12], edx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_275
	jmp	.LBB2_332
.LBB2_18:
	cmp	edi, 7
	jg	.LBB2_37
# %bb.19:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_55
# %bb.20:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_58
# %bb.21:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_332
# %bb.22:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.23:
	mov	r11d, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_24
# %bb.85:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_139
# %bb.86:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_139
.LBB2_24:
	xor	esi, esi
.LBB2_208:
	mov	rdx, rsi
	not	rdx
	add	rdx, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_210
	.p2align	4, 0x90
.LBB2_209:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_209
.LBB2_210:
	cmp	rdx, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_211:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_211
	jmp	.LBB2_332
.LBB2_25:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_61
# %bb.26:
	cmp	edi, 11
	je	.LBB2_70
# %bb.27:
	cmp	edi, 12
	jne	.LBB2_332
# %bb.28:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.29:
	vmovsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB2_30
# %bb.115:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_168
# %bb.116:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_168
.LBB2_30:
	xor	edx, edx
.LBB2_288:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_290
	.p2align	4, 0x90
.LBB2_289:                              # =>This Inner Loop Header: Depth=1
	vmulsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_289
.LBB2_290:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_291:                              # =>This Inner Loop Header: Depth=1
	vmulsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 8]
	vmovsd	qword ptr [r8 + 8*rdx + 8], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 16]
	vmovsd	qword ptr [r8 + 8*rdx + 16], xmm1
	vmulsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 24]
	vmovsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_291
	jmp	.LBB2_332
.LBB2_31:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_64
# %bb.32:
	cmp	edi, 11
	je	.LBB2_73
# %bb.33:
	cmp	edi, 12
	jne	.LBB2_332
# %bb.34:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.35:
	vmovsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB2_36
# %bb.118:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_171
# %bb.119:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_171
.LBB2_36:
	xor	edx, edx
.LBB2_296:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_298
	.p2align	4, 0x90
.LBB2_297:                              # =>This Inner Loop Header: Depth=1
	vaddsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_297
.LBB2_298:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_299:                              # =>This Inner Loop Header: Depth=1
	vaddsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 8]
	vmovsd	qword ptr [r8 + 8*rdx + 8], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 16]
	vmovsd	qword ptr [r8 + 8*rdx + 16], xmm1
	vaddsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 24]
	vmovsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_299
	jmp	.LBB2_332
.LBB2_37:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_67
# %bb.38:
	cmp	edi, 11
	je	.LBB2_76
# %bb.39:
	cmp	edi, 12
	jne	.LBB2_332
# %bb.40:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.41:
	vmovsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB2_42
# %bb.121:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_174
# %bb.122:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_174
.LBB2_42:
	xor	edx, edx
.LBB2_304:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_306
	.p2align	4, 0x90
.LBB2_305:                              # =>This Inner Loop Header: Depth=1
	vsubsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_305
.LBB2_306:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_307:                              # =>This Inner Loop Header: Depth=1
	vsubsd	xmm1, xmm0, qword ptr [rcx + 8*rdx]
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	vsubsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 8]
	vmovsd	qword ptr [r8 + 8*rdx + 8], xmm1
	vsubsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 16]
	vmovsd	qword ptr [r8 + 8*rdx + 16], xmm1
	vsubsd	xmm1, xmm0, qword ptr [rcx + 8*rdx + 24]
	vmovsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_307
	jmp	.LBB2_332
.LBB2_43:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.44:
	mov	dl, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_45
# %bb.88:
	lea	rax, [rcx + r10]
	cmp	rax, r8
	jbe	.LBB2_142
# %bb.89:
	lea	rax, [r8 + r10]
	cmp	rax, rcx
	jbe	.LBB2_142
.LBB2_45:
	xor	edi, edi
.LBB2_192:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB2_194
	.p2align	4, 0x90
.LBB2_193:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	dl
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB2_193
.LBB2_194:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_195:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	dl
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rcx + rdi + 1]
	mul	dl
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rcx + rdi + 2]
	mul	dl
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rcx + rdi + 3]
	mul	dl
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB2_195
	jmp	.LBB2_332
.LBB2_46:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.47:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_48
# %bb.91:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_144
# %bb.92:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_144
.LBB2_48:
	xor	esi, esi
.LBB2_216:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdx, r10
	and	rdx, 3
	je	.LBB2_218
	.p2align	4, 0x90
.LBB2_217:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rsi]
	imul	di, ax
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rdx, -1
	jne	.LBB2_217
.LBB2_218:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_219:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	movzx	edx, word ptr [rcx + 2*rsi + 2]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 2], dx
	movzx	edx, word ptr [rcx + 2*rsi + 4]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 4], dx
	movzx	edx, word ptr [rcx + 2*rsi + 6]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_219
	jmp	.LBB2_332
.LBB2_49:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.50:
	mov	al, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 128
	jb	.LBB2_51
# %bb.94:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB2_147
# %bb.95:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB2_147
.LBB2_51:
	xor	esi, esi
.LBB2_280:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_282
	.p2align	4, 0x90
.LBB2_281:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, byte ptr [rcx + rsi]
	add	dl, al
	mov	byte ptr [r8 + rsi], dl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_281
.LBB2_282:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_283:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, byte ptr [rcx + rsi]
	add	dl, al
	mov	byte ptr [r8 + rsi], dl
	movzx	edx, byte ptr [rcx + rsi + 1]
	add	dl, al
	mov	byte ptr [r8 + rsi + 1], dl
	movzx	edx, byte ptr [rcx + rsi + 2]
	add	dl, al
	mov	byte ptr [r8 + rsi + 2], dl
	movzx	edx, byte ptr [rcx + rsi + 3]
	add	dl, al
	mov	byte ptr [r8 + rsi + 3], dl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_283
	jmp	.LBB2_332
.LBB2_52:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.53:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_54
# %bb.97:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_150
# %bb.98:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_150
.LBB2_54:
	xor	esi, esi
.LBB2_224:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdx, r10
	and	rdx, 3
	je	.LBB2_226
	.p2align	4, 0x90
.LBB2_225:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rsi]
	add	di, ax
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rdx, -1
	jne	.LBB2_225
.LBB2_226:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_227:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	movzx	edx, word ptr [rcx + 2*rsi + 2]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 2], dx
	movzx	edx, word ptr [rcx + 2*rsi + 4]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 4], dx
	movzx	edx, word ptr [rcx + 2*rsi + 6]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_227
	jmp	.LBB2_332
.LBB2_55:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.56:
	mov	al, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 128
	jb	.LBB2_57
# %bb.100:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB2_153
# %bb.101:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB2_153
.LBB2_57:
	xor	esi, esi
.LBB2_232:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_234
	.p2align	4, 0x90
.LBB2_233:                              # =>This Inner Loop Header: Depth=1
	mov	edx, eax
	sub	dl, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], dl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_233
.LBB2_234:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_235:                              # =>This Inner Loop Header: Depth=1
	mov	edx, eax
	sub	dl, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], dl
	mov	edx, eax
	sub	dl, byte ptr [rcx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], dl
	mov	edx, eax
	sub	dl, byte ptr [rcx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], dl
	mov	edx, eax
	sub	dl, byte ptr [rcx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], dl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_235
	jmp	.LBB2_332
.LBB2_58:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.59:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_60
# %bb.103:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_156
# %bb.104:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_156
.LBB2_60:
	xor	esi, esi
.LBB2_240:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdx, r10
	and	rdx, 3
	je	.LBB2_242
	.p2align	4, 0x90
.LBB2_241:                              # =>This Inner Loop Header: Depth=1
	mov	edi, eax
	sub	di, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], di
	add	rsi, 1
	add	rdx, -1
	jne	.LBB2_241
.LBB2_242:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_243:                              # =>This Inner Loop Header: Depth=1
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_243
	jmp	.LBB2_332
.LBB2_61:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.62:
	mov	rax, qword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_63
# %bb.106:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB2_159
# %bb.107:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB2_159
.LBB2_63:
	xor	esi, esi
.LBB2_248:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_250
	.p2align	4, 0x90
.LBB2_249:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_249
.LBB2_250:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_251:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 8]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 16]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 24]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rdx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_251
	jmp	.LBB2_332
.LBB2_64:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.65:
	mov	rax, qword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_66
# %bb.109:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB2_162
# %bb.110:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB2_162
.LBB2_66:
	xor	esi, esi
.LBB2_256:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_258
	.p2align	4, 0x90
.LBB2_257:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_257
.LBB2_258:
	cmp	r9, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_259:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 8]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 16]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 24]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rdx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_259
	jmp	.LBB2_332
.LBB2_67:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.68:
	mov	r11, qword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_69
# %bb.112:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB2_165
# %bb.113:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB2_165
.LBB2_69:
	xor	esi, esi
.LBB2_264:
	mov	rdx, rsi
	not	rdx
	add	rdx, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_266
	.p2align	4, 0x90
.LBB2_265:                              # =>This Inner Loop Header: Depth=1
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_265
.LBB2_266:
	cmp	rdx, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_267:                              # =>This Inner Loop Header: Depth=1
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_267
	jmp	.LBB2_332
.LBB2_70:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.71:
	vmovss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB2_72
# %bb.124:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_177
# %bb.125:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_177
.LBB2_72:
	xor	edx, edx
.LBB2_312:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_314
	.p2align	4, 0x90
.LBB2_313:                              # =>This Inner Loop Header: Depth=1
	vmulss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_313
.LBB2_314:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_315:                              # =>This Inner Loop Header: Depth=1
	vmulss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	vmulss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 4]
	vmovss	dword ptr [r8 + 4*rdx + 4], xmm1
	vmulss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 8]
	vmovss	dword ptr [r8 + 4*rdx + 8], xmm1
	vmulss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 12]
	vmovss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_315
	jmp	.LBB2_332
.LBB2_73:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.74:
	vmovss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB2_75
# %bb.127:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_180
# %bb.128:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_180
.LBB2_75:
	xor	edx, edx
.LBB2_320:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_322
	.p2align	4, 0x90
.LBB2_321:                              # =>This Inner Loop Header: Depth=1
	vaddss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_321
.LBB2_322:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_323:                              # =>This Inner Loop Header: Depth=1
	vaddss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	vaddss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 4]
	vmovss	dword ptr [r8 + 4*rdx + 4], xmm1
	vaddss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 8]
	vmovss	dword ptr [r8 + 4*rdx + 8], xmm1
	vaddss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 12]
	vmovss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_323
	jmp	.LBB2_332
.LBB2_76:
	test	r9d, r9d
	jle	.LBB2_332
# %bb.77:
	vmovss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB2_78
# %bb.130:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_183
# %bb.131:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_183
.LBB2_78:
	xor	edx, edx
.LBB2_328:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_330
	.p2align	4, 0x90
.LBB2_329:                              # =>This Inner Loop Header: Depth=1
	vsubss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_329
.LBB2_330:
	cmp	rsi, 3
	jb	.LBB2_332
	.p2align	4, 0x90
.LBB2_331:                              # =>This Inner Loop Header: Depth=1
	vsubss	xmm1, xmm0, dword ptr [rcx + 4*rdx]
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	vsubss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 4]
	vmovss	dword ptr [r8 + 4*rdx + 4], xmm1
	vsubss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 8]
	vmovss	dword ptr [r8 + 4*rdx + 8], xmm1
	vsubss	xmm1, xmm0, dword ptr [rcx + 4*rdx + 12]
	vmovss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_331
	jmp	.LBB2_332
.LBB2_133:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastd	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_196
# %bb.134:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_135:                              # =>This Inner Loop Header: Depth=1
	vpmulld	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpmulld	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpmulld	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpmulld	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vpmulld	ymm1, ymm0, ymmword ptr [rcx + 4*rdi + 128]
	vpmulld	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 160]
	vpmulld	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 192]
	vpmulld	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_135
	jmp	.LBB2_197
.LBB2_136:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastd	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_268
# %bb.137:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_138:                              # =>This Inner Loop Header: Depth=1
	vpaddd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpaddd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpaddd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpaddd	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vpaddd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi + 128]
	vpaddd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 160]
	vpaddd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 192]
	vpaddd	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_138
	jmp	.LBB2_269
.LBB2_139:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, r11d
	vpbroadcastd	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_204
# %bb.140:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_141:                              # =>This Inner Loop Header: Depth=1
	vpsubd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpsubd	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm4
	vpsubd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi + 128]
	vpsubd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 160]
	vpsubd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 192]
	vpsubd	ymm4, ymm0, ymmword ptr [rcx + 4*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_141
	jmp	.LBB2_205
.LBB2_142:
	mov	edi, r10d
	and	edi, -32
	vmovd	xmm0, edx
	vpbroadcastb	ymm0, xmm0
	lea	rsi, [rdi - 32]
	mov	rax, rsi
	shr	rax, 5
	add	rax, 1
	mov	r9d, eax
	and	r9d, 3
	cmp	rsi, 96
	jae	.LBB2_186
# %bb.143:
	xor	esi, esi
	jmp	.LBB2_188
.LBB2_144:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_212
# %bb.145:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_146:                              # =>This Inner Loop Header: Depth=1
	vpmullw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpmullw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vpmullw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi + 64]
	vpmullw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_146
	jmp	.LBB2_213
.LBB2_147:
	mov	esi, r10d
	and	esi, -128
	vmovd	xmm0, eax
	vpbroadcastb	ymm0, xmm0
	lea	rdx, [rsi - 128]
	mov	r9, rdx
	shr	r9, 7
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_276
# %bb.148:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_149:                              # =>This Inner Loop Header: Depth=1
	vpaddb	ymm1, ymm0, ymmword ptr [rcx + rdi]
	vpaddb	ymm2, ymm0, ymmword ptr [rcx + rdi + 32]
	vpaddb	ymm3, ymm0, ymmword ptr [rcx + rdi + 64]
	vpaddb	ymm4, ymm0, ymmword ptr [rcx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm4
	vpaddb	ymm1, ymm0, ymmword ptr [rcx + rdi + 128]
	vpaddb	ymm2, ymm0, ymmword ptr [rcx + rdi + 160]
	vpaddb	ymm3, ymm0, ymmword ptr [rcx + rdi + 192]
	vpaddb	ymm4, ymm0, ymmword ptr [rcx + rdi + 224]
	vmovdqu	ymmword ptr [r8 + rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 224], ymm4
	add	rdi, 256
	add	rdx, 2
	jne	.LBB2_149
	jmp	.LBB2_277
.LBB2_150:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_220
# %bb.151:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_152:                              # =>This Inner Loop Header: Depth=1
	vpaddw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpaddw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vpaddw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi + 64]
	vpaddw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_152
	jmp	.LBB2_221
.LBB2_153:
	mov	esi, r10d
	and	esi, -128
	vmovd	xmm0, eax
	vpbroadcastb	ymm0, xmm0
	lea	rdx, [rsi - 128]
	mov	r9, rdx
	shr	r9, 7
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_228
# %bb.154:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_155:                              # =>This Inner Loop Header: Depth=1
	vpsubb	ymm1, ymm0, ymmword ptr [rcx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rcx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rcx + rdi + 64]
	vpsubb	ymm4, ymm0, ymmword ptr [rcx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm4
	vpsubb	ymm1, ymm0, ymmword ptr [rcx + rdi + 128]
	vpsubb	ymm2, ymm0, ymmword ptr [rcx + rdi + 160]
	vpsubb	ymm3, ymm0, ymmword ptr [rcx + rdi + 192]
	vpsubb	ymm4, ymm0, ymmword ptr [rcx + rdi + 224]
	vmovdqu	ymmword ptr [r8 + rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 224], ymm4
	add	rdi, 256
	add	rdx, 2
	jne	.LBB2_155
	jmp	.LBB2_229
.LBB2_156:
	mov	esi, r10d
	and	esi, -32
	vmovd	xmm0, eax
	vpbroadcastw	ymm0, xmm0
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_236
# %bb.157:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_158:                              # =>This Inner Loop Header: Depth=1
	vpsubw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpsubw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm2
	vpsubw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi + 64]
	vpsubw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_158
	jmp	.LBB2_237
.LBB2_159:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, rax
	vpbroadcastq	ymm0, xmm0
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	vpsrlq	ymm1, ymm0, 32
	test	rdx, rdx
	je	.LBB2_244
# %bb.160:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_161:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm2, ymmword ptr [rcx + 8*rdi]
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rdi + 32]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rdi + 64]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rdi + 96]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm6, ymm5, ymm1
	vpsrlq	ymm7, ymm5, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm5, ymm5, ymm0
	vpaddq	ymm5, ymm5, ymm6
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vmovdqu	ymm2, ymmword ptr [rcx + 8*rdi + 128]
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rdi + 160]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rdi + 192]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rdi + 224]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm6, ymm5, ymm1
	vpsrlq	ymm7, ymm5, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm5, ymm5, ymm0
	vpaddq	ymm5, ymm5, ymm6
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_161
	jmp	.LBB2_245
.LBB2_162:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, rax
	vpbroadcastq	ymm0, xmm0
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_252
# %bb.163:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_164:                              # =>This Inner Loop Header: Depth=1
	vpaddq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi]
	vpaddq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 32]
	vpaddq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 64]
	vpaddq	ymm4, ymm0, ymmword ptr [rcx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm4
	vpaddq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi + 128]
	vpaddq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 160]
	vpaddq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 192]
	vpaddq	ymm4, ymm0, ymmword ptr [rcx + 8*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_164
	jmp	.LBB2_253
.LBB2_165:
	mov	esi, r10d
	and	esi, -16
	vmovq	xmm0, r11
	vpbroadcastq	ymm0, xmm0
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_260
# %bb.166:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_167:                              # =>This Inner Loop Header: Depth=1
	vpsubq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 64]
	vpsubq	ymm4, ymm0, ymmword ptr [rcx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm4
	vpsubq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi + 128]
	vpsubq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 160]
	vpsubq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 192]
	vpsubq	ymm4, ymm0, ymmword ptr [rcx + 8*rdi + 224]
	vmovdqu	ymmword ptr [r8 + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_167
	jmp	.LBB2_261
.LBB2_168:
	mov	edx, eax
	and	edx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_284
# %bb.169:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_170:                              # =>This Inner Loop Header: Depth=1
	vmulpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vmulpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vmulpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vmulpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vmulpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi + 128]
	vmulpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 160]
	vmulpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 192]
	vmulpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 224]
	vmovupd	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rsi, 2
	jne	.LBB2_170
	jmp	.LBB2_285
.LBB2_171:
	mov	edx, eax
	and	edx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_292
# %bb.172:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_173:                              # =>This Inner Loop Header: Depth=1
	vaddpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vaddpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vaddpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vaddpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vaddpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi + 128]
	vaddpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 160]
	vaddpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 192]
	vaddpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 224]
	vmovupd	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rsi, 2
	jne	.LBB2_173
	jmp	.LBB2_293
.LBB2_174:
	mov	edx, eax
	and	edx, -16
	vbroadcastsd	ymm1, xmm0
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_300
# %bb.175:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_176:                              # =>This Inner Loop Header: Depth=1
	vsubpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vsubpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vsubpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vsubpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm5
	vsubpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi + 128]
	vsubpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 160]
	vsubpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 192]
	vsubpd	ymm5, ymm1, ymmword ptr [rcx + 8*rdi + 224]
	vmovupd	ymmword ptr [r8 + 8*rdi + 128], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 160], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 192], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 224], ymm5
	add	rdi, 32
	add	rsi, 2
	jne	.LBB2_176
	jmp	.LBB2_301
.LBB2_177:
	mov	edx, eax
	and	edx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_308
# %bb.178:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_179:                              # =>This Inner Loop Header: Depth=1
	vmulps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vmulps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vmulps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vmulps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm5
	vmulps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi + 128]
	vmulps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 160]
	vmulps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 192]
	vmulps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 224]
	vmovups	ymmword ptr [r8 + 4*rdi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 224], ymm5
	add	rdi, 64
	add	rsi, 2
	jne	.LBB2_179
	jmp	.LBB2_309
.LBB2_180:
	mov	edx, eax
	and	edx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_316
# %bb.181:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_182:                              # =>This Inner Loop Header: Depth=1
	vaddps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vaddps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vaddps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vaddps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm5
	vaddps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi + 128]
	vaddps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 160]
	vaddps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 192]
	vaddps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 224]
	vmovups	ymmword ptr [r8 + 4*rdi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 224], ymm5
	add	rdi, 64
	add	rsi, 2
	jne	.LBB2_182
	jmp	.LBB2_317
.LBB2_183:
	mov	edx, eax
	and	edx, -32
	vbroadcastss	ymm1, xmm0
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_324
# %bb.184:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_185:                              # =>This Inner Loop Header: Depth=1
	vsubps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vsubps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vsubps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vsubps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm5
	vsubps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi + 128]
	vsubps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 160]
	vsubps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 192]
	vsubps	ymm5, ymm1, ymmword ptr [rcx + 4*rdi + 224]
	vmovups	ymmword ptr [r8 + 4*rdi + 128], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 160], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 192], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 224], ymm5
	add	rdi, 64
	add	rsi, 2
	jne	.LBB2_185
	jmp	.LBB2_325
.LBB2_186:
	and	rax, -4
	neg	rax
	xor	esi, esi
	vpunpckhbw	ymm1, ymm0, ymm0        # ymm1 = ymm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI2_0] # ymm2 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpunpcklbw	ymm3, ymm0, ymm0        # ymm3 = ymm0[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
.LBB2_187:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rcx + rsi]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi], ymm4
	vmovdqu	ymm4, ymmword ptr [rcx + rsi + 32]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 32], ymm4
	vmovdqu	ymm4, ymmword ptr [rcx + rsi + 64]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 64], ymm4
	vmovdqu	ymm4, ymmword ptr [rcx + rsi + 96]
	vpunpckhbw	ymm5, ymm4, ymm4        # ymm5 = ymm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm5, ymm5, ymm1
	vpand	ymm5, ymm5, ymm2
	vpunpcklbw	ymm4, ymm4, ymm4        # ymm4 = ymm4[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm4, ymm4, ymm3
	vpand	ymm4, ymm4, ymm2
	vpackuswb	ymm4, ymm4, ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 96], ymm4
	sub	rsi, -128
	add	rax, 4
	jne	.LBB2_187
.LBB2_188:
	test	r9, r9
	je	.LBB2_191
# %bb.189:
	neg	r9
	vpunpckhbw	ymm1, ymm0, ymm0        # ymm1 = ymm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI2_0] # ymm2 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpunpcklbw	ymm0, ymm0, ymm0        # ymm0 = ymm0[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
.LBB2_190:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + rsi]
	vpunpckhbw	ymm4, ymm3, ymm3        # ymm4 = ymm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15,24,24,25,25,26,26,27,27,28,28,29,29,30,30,31,31]
	vpmullw	ymm4, ymm4, ymm1
	vpand	ymm4, ymm4, ymm2
	vpunpcklbw	ymm3, ymm3, ymm3        # ymm3 = ymm3[0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23]
	vpmullw	ymm3, ymm3, ymm0
	vpand	ymm3, ymm3, ymm2
	vpackuswb	ymm3, ymm3, ymm4
	vmovdqu	ymmword ptr [r8 + rsi], ymm3
	add	rsi, 32
	inc	r9
	jne	.LBB2_190
.LBB2_191:
	cmp	rdi, r10
	je	.LBB2_332
	jmp	.LBB2_192
.LBB2_196:
	xor	edi, edi
.LBB2_197:
	test	r9b, 1
	je	.LBB2_199
# %bb.198:
	vpmulld	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpmulld	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpmulld	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpmulld	ymm0, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB2_199:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_200
.LBB2_204:
	xor	edi, edi
.LBB2_205:
	test	r9b, 1
	je	.LBB2_207
# %bb.206:
	vpsubd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpsubd	ymm0, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB2_207:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_208
.LBB2_212:
	xor	edi, edi
.LBB2_213:
	test	r9b, 1
	je	.LBB2_215
# %bb.214:
	vpmullw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpmullw	ymm0, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB2_215:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_216
.LBB2_220:
	xor	edi, edi
.LBB2_221:
	test	r9b, 1
	je	.LBB2_223
# %bb.222:
	vpaddw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpaddw	ymm0, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB2_223:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_224
.LBB2_228:
	xor	edi, edi
.LBB2_229:
	test	r9b, 1
	je	.LBB2_231
# %bb.230:
	vpsubb	ymm1, ymm0, ymmword ptr [rcx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rcx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rcx + rdi + 64]
	vpsubb	ymm0, ymm0, ymmword ptr [rcx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm0
.LBB2_231:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_232
.LBB2_236:
	xor	edi, edi
.LBB2_237:
	test	r9b, 1
	je	.LBB2_239
# %bb.238:
	vpsubw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vpsubw	ymm0, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB2_239:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_240
.LBB2_244:
	xor	edi, edi
.LBB2_245:
	test	r9b, 1
	je	.LBB2_247
# %bb.246:
	vmovdqu	ymm2, ymmword ptr [rcx + 8*rdi]
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rdi + 32]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rdi + 64]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rdi + 96]
	vpmuludq	ymm6, ymm2, ymm1
	vpsrlq	ymm7, ymm2, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm2, ymm2, ymm0
	vpaddq	ymm2, ymm2, ymm6
	vpmuludq	ymm6, ymm3, ymm1
	vpsrlq	ymm7, ymm3, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm3, ymm3, ymm0
	vpaddq	ymm3, ymm3, ymm6
	vpmuludq	ymm6, ymm4, ymm1
	vpsrlq	ymm7, ymm4, 32
	vpmuludq	ymm7, ymm7, ymm0
	vpaddq	ymm6, ymm6, ymm7
	vpsllq	ymm6, ymm6, 32
	vpmuludq	ymm4, ymm4, ymm0
	vpaddq	ymm4, ymm4, ymm6
	vpmuludq	ymm1, ymm5, ymm1
	vpsrlq	ymm6, ymm5, 32
	vpmuludq	ymm6, ymm6, ymm0
	vpaddq	ymm1, ymm1, ymm6
	vpsllq	ymm1, ymm1, 32
	vpmuludq	ymm0, ymm5, ymm0
	vpaddq	ymm0, ymm0, ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB2_247:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_248
.LBB2_252:
	xor	edi, edi
.LBB2_253:
	test	r9b, 1
	je	.LBB2_255
# %bb.254:
	vpaddq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi]
	vpaddq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 32]
	vpaddq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 64]
	vpaddq	ymm0, ymm0, ymmword ptr [rcx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB2_255:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_256
.LBB2_260:
	xor	edi, edi
.LBB2_261:
	test	r9b, 1
	je	.LBB2_263
# %bb.262:
	vpsubq	ymm1, ymm0, ymmword ptr [rcx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rcx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rcx + 8*rdi + 64]
	vpsubq	ymm0, ymm0, ymmword ptr [rcx + 8*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 8*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rdi + 96], ymm0
.LBB2_263:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_264
.LBB2_268:
	xor	edi, edi
.LBB2_269:
	test	r9b, 1
	je	.LBB2_271
# %bb.270:
	vpaddd	ymm1, ymm0, ymmword ptr [rcx + 4*rdi]
	vpaddd	ymm2, ymm0, ymmword ptr [rcx + 4*rdi + 32]
	vpaddd	ymm3, ymm0, ymmword ptr [rcx + 4*rdi + 64]
	vpaddd	ymm0, ymm0, ymmword ptr [rcx + 4*rdi + 96]
	vmovdqu	ymmword ptr [r8 + 4*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rdi + 96], ymm0
.LBB2_271:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_272
.LBB2_276:
	xor	edi, edi
.LBB2_277:
	test	r9b, 1
	je	.LBB2_279
# %bb.278:
	vpaddb	ymm1, ymm0, ymmword ptr [rcx + rdi]
	vpaddb	ymm2, ymm0, ymmword ptr [rcx + rdi + 32]
	vpaddb	ymm3, ymm0, ymmword ptr [rcx + rdi + 64]
	vpaddb	ymm0, ymm0, ymmword ptr [rcx + rdi + 96]
	vmovdqu	ymmword ptr [r8 + rdi], ymm1
	vmovdqu	ymmword ptr [r8 + rdi + 32], ymm2
	vmovdqu	ymmword ptr [r8 + rdi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + rdi + 96], ymm0
.LBB2_279:
	cmp	rsi, r10
	je	.LBB2_332
	jmp	.LBB2_280
.LBB2_284:
	xor	edi, edi
.LBB2_285:
	test	r9b, 1
	je	.LBB2_287
# %bb.286:
	vmulpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vmulpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vmulpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vmulpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm1
.LBB2_287:
	cmp	rdx, rax
	je	.LBB2_332
	jmp	.LBB2_288
.LBB2_292:
	xor	edi, edi
.LBB2_293:
	test	r9b, 1
	je	.LBB2_295
# %bb.294:
	vaddpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vaddpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vaddpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vaddpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm1
.LBB2_295:
	cmp	rdx, rax
	je	.LBB2_332
	jmp	.LBB2_296
.LBB2_300:
	xor	edi, edi
.LBB2_301:
	test	r9b, 1
	je	.LBB2_303
# %bb.302:
	vsubpd	ymm2, ymm1, ymmword ptr [rcx + 8*rdi]
	vsubpd	ymm3, ymm1, ymmword ptr [rcx + 8*rdi + 32]
	vsubpd	ymm4, ymm1, ymmword ptr [rcx + 8*rdi + 64]
	vsubpd	ymm1, ymm1, ymmword ptr [rcx + 8*rdi + 96]
	vmovupd	ymmword ptr [r8 + 8*rdi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rdi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rdi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rdi + 96], ymm1
.LBB2_303:
	cmp	rdx, rax
	je	.LBB2_332
	jmp	.LBB2_304
.LBB2_308:
	xor	edi, edi
.LBB2_309:
	test	r9b, 1
	je	.LBB2_311
# %bb.310:
	vmulps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vmulps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vmulps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vmulps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm1
.LBB2_311:
	cmp	rdx, rax
	je	.LBB2_332
	jmp	.LBB2_312
.LBB2_316:
	xor	edi, edi
.LBB2_317:
	test	r9b, 1
	je	.LBB2_319
# %bb.318:
	vaddps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vaddps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vaddps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vaddps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm1
.LBB2_319:
	cmp	rdx, rax
	je	.LBB2_332
	jmp	.LBB2_320
.LBB2_324:
	xor	edi, edi
.LBB2_325:
	test	r9b, 1
	je	.LBB2_327
# %bb.326:
	vsubps	ymm2, ymm1, ymmword ptr [rcx + 4*rdi]
	vsubps	ymm3, ymm1, ymmword ptr [rcx + 4*rdi + 32]
	vsubps	ymm4, ymm1, ymmword ptr [rcx + 4*rdi + 64]
	vsubps	ymm1, ymm1, ymmword ptr [rcx + 4*rdi + 96]
	vmovups	ymmword ptr [r8 + 4*rdi], ymm2
	vmovups	ymmword ptr [r8 + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rdi + 96], ymm1
.LBB2_327:
	cmp	rdx, rax
	jne	.LBB2_328
.LBB2_332:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end2:
	.size	arithmetic_scalar_arr_avx2, .Lfunc_end2-arithmetic_scalar_arr_avx2
                                        # -- End function
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3                               # -- Begin function arithmetic_unary_same_types_avx2
.LCPI3_0:
	.quad	0x8000000000000000              # double -0
.LCPI3_1:
	.quad	0x3ff0000000000000              # double 1
.LCPI3_4:
	.quad	1                               # 0x1
.LCPI3_8:
	.quad	9223372036854775807             # 0x7fffffffffffffff
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4
.LCPI3_2:
	.quad	0x8000000000000000              # double -0
	.quad	0x8000000000000000              # double -0
.LCPI3_11:
	.byte	0                               # 0x0
	.byte	4                               # 0x4
	.byte	8                               # 0x8
	.byte	12                              # 0xc
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.section	.rodata.cst4,"aM",@progbits,4
	.p2align	2
.LCPI3_3:
	.long	1                               # 0x1
.LCPI3_7:
	.long	0x80000000                      # float -0
.LCPI3_9:
	.long	2147483647                      # 0x7fffffff
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5
.LCPI3_5:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
.LCPI3_6:
	.zero	32,1
.LCPI3_10:
	.byte	0                               # 0x0
	.byte	1                               # 0x1
	.byte	4                               # 0x4
	.byte	5                               # 0x5
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	14                              # 0xe
	.byte	15                              # 0xf
	.byte	16                              # 0x10
	.byte	17                              # 0x11
	.byte	20                              # 0x14
	.byte	21                              # 0x15
	.byte	24                              # 0x18
	.byte	25                              # 0x19
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	24                              # 0x18
	.byte	25                              # 0x19
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	30                              # 0x1e
	.byte	31                              # 0x1f
	.text
	.globl	arithmetic_unary_same_types_avx2
	.p2align	4, 0x90
	.type	arithmetic_unary_same_types_avx2,@function
arithmetic_unary_same_types_avx2:       # @arithmetic_unary_same_types_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 19
	jle	.LBB3_4
# %bb.1:
	cmp	sil, 20
	je	.LBB3_21
# %bb.2:
	cmp	sil, 26
	je	.LBB3_29
# %bb.3:
	cmp	sil, 25
	je	.LBB3_13
	jmp	.LBB3_623
.LBB3_4:
	cmp	sil, 4
	je	.LBB3_13
# %bb.5:
	cmp	sil, 5
	jne	.LBB3_623
# %bb.6:
	cmp	edi, 7
	jg	.LBB3_58
# %bb.7:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB3_94
# %bb.8:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB3_97
# %bb.9:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB3_623
# %bb.10:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.11:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_12
# %bb.160:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_264
# %bb.161:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_264
.LBB3_12:
	xor	esi, esi
.LBB3_522:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_524
	.p2align	4, 0x90
.LBB3_523:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_523
.LBB3_524:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_525:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_525
	jmp	.LBB3_623
.LBB3_13:
	cmp	edi, 6
	jg	.LBB3_37
# %bb.14:
	cmp	edi, 3
	jle	.LBB3_64
# %bb.15:
	cmp	edi, 4
	je	.LBB3_100
# %bb.16:
	cmp	edi, 5
	je	.LBB3_103
# %bb.17:
	cmp	edi, 6
	jne	.LBB3_623
# %bb.18:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.19:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_20
# %bb.163:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_267
# %bb.164:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_267
.LBB3_20:
	xor	esi, esi
.LBB3_456:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_458
	.p2align	4, 0x90
.LBB3_457:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_457
.LBB3_458:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_459:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_459
	jmp	.LBB3_623
.LBB3_21:
	cmp	edi, 6
	jg	.LBB3_44
# %bb.22:
	cmp	edi, 3
	jle	.LBB3_74
# %bb.23:
	cmp	edi, 4
	je	.LBB3_121
# %bb.24:
	cmp	edi, 5
	je	.LBB3_124
# %bb.25:
	cmp	edi, 6
	jne	.LBB3_623
# %bb.26:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.27:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_28
# %bb.202:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_317
# %bb.203:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_317
.LBB3_28:
	xor	esi, esi
.LBB3_320:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_322
.LBB3_321:                              # =>This Inner Loop Header: Depth=1
	xor	edi, edi
	cmp	dword ptr [rdx + 4*rsi], 0
	setne	dil
	mov	dword ptr [rcx + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_321
.LBB3_322:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_323:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 4], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 8], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 12], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_323
	jmp	.LBB3_623
.LBB3_29:
	cmp	edi, 6
	jg	.LBB3_51
# %bb.30:
	cmp	edi, 3
	jle	.LBB3_79
# %bb.31:
	cmp	edi, 4
	je	.LBB3_127
# %bb.32:
	cmp	edi, 5
	je	.LBB3_130
# %bb.33:
	cmp	edi, 6
	jne	.LBB3_623
# %bb.34:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.35:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB3_205
# %bb.36:
	xor	edx, edx
	jmp	.LBB3_330
.LBB3_37:
	cmp	edi, 8
	jle	.LBB3_69
# %bb.38:
	cmp	edi, 9
	je	.LBB3_106
# %bb.39:
	cmp	edi, 11
	je	.LBB3_109
# %bb.40:
	cmp	edi, 12
	jne	.LBB3_623
# %bb.41:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.42:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_43
# %bb.166:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_270
# %bb.167:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_270
.LBB3_43:
	xor	esi, esi
.LBB3_464:
	movabs	r10, 9223372036854775807
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_466
	.p2align	4, 0x90
.LBB3_465:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rdx + 8*rsi]
	and	rdi, r10
	mov	qword ptr [rcx + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_465
.LBB3_466:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_467:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_467
	jmp	.LBB3_623
.LBB3_44:
	cmp	edi, 8
	jle	.LBB3_84
# %bb.45:
	cmp	edi, 9
	je	.LBB3_133
# %bb.46:
	cmp	edi, 11
	je	.LBB3_136
# %bb.47:
	cmp	edi, 12
	jne	.LBB3_623
# %bb.48:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.49:
	mov	eax, r8d
	cmp	r8d, 16
	jb	.LBB3_50
# %bb.207:
	lea	rsi, [rdx + 8*rax]
	cmp	rsi, rcx
	jbe	.LBB3_331
# %bb.208:
	lea	rsi, [rcx + 8*rax]
	cmp	rsi, rdx
	jbe	.LBB3_331
.LBB3_50:
	xor	esi, esi
.LBB3_334:
	mov	rdi, rsi
	not	rdi
	test	al, 1
	je	.LBB3_336
# %bb.335:
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vandpd	xmm1, xmm0, xmmword ptr [rip + .LCPI3_2]
	vmovddup	xmm2, qword ptr [rip + .LCPI3_1] # xmm2 = [1.0E+0,1.0E+0]
                                        # xmm2 = mem[0,0]
	vorpd	xmm1, xmm2, xmm1
	vxorpd	xmm2, xmm2, xmm2
	vcmpeqsd	xmm2, xmm0, xmm2
	vandnpd	xmm1, xmm2, xmm1
	vcmpunordsd	xmm2, xmm0, xmm0
	vblendvpd	xmm0, xmm1, xmm0, xmm2
	vmovlpd	qword ptr [rcx + 8*rsi], xmm0
	or	rsi, 1
.LBB3_336:
	add	rdi, rax
	je	.LBB3_623
# %bb.337:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI3_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI3_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB3_338:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rdx + 8*rsi]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vmovlpd	qword ptr [rcx + 8*rsi], xmm3
	vmovsd	xmm3, qword ptr [rdx + 8*rsi + 8] # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vmovlpd	qword ptr [rcx + 8*rsi + 8], xmm3
	add	rsi, 2
	cmp	rax, rsi
	jne	.LBB3_338
	jmp	.LBB3_623
.LBB3_51:
	cmp	edi, 8
	jle	.LBB3_89
# %bb.52:
	cmp	edi, 9
	je	.LBB3_139
# %bb.53:
	cmp	edi, 11
	je	.LBB3_142
# %bb.54:
	cmp	edi, 12
	jne	.LBB3_623
# %bb.55:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.56:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_57
# %bb.210:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_339
# %bb.211:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_339
.LBB3_57:
	xor	esi, esi
.LBB3_538:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_541
# %bb.539:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI3_2] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_540:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_540
.LBB3_541:
	cmp	rax, 3
	jb	.LBB3_623
# %bb.542:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI3_2] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_543:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 8] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 8], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 16] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 16], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 24] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_543
	jmp	.LBB3_623
.LBB3_58:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB3_112
# %bb.59:
	cmp	edi, 11
	je	.LBB3_145
# %bb.60:
	cmp	edi, 12
	jne	.LBB3_623
# %bb.61:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.62:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_63
# %bb.213:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_342
# %bb.214:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_342
.LBB3_63:
	xor	esi, esi
.LBB3_548:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_551
# %bb.549:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI3_2] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_550:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_550
.LBB3_551:
	cmp	rax, 3
	jb	.LBB3_623
# %bb.552:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI3_2] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_553:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 8] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 8], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 16] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 16], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rsi + 24] # xmm1 = mem[0],zero
	vxorpd	xmm1, xmm1, xmm0
	vmovlpd	qword ptr [rcx + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_553
	jmp	.LBB3_623
.LBB3_64:
	cmp	edi, 2
	je	.LBB3_115
# %bb.65:
	cmp	edi, 3
	jne	.LBB3_623
# %bb.66:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.67:
	mov	r10d, r8d
	cmp	r8d, 32
	jb	.LBB3_68
# %bb.169:
	lea	rsi, [rdx + r10]
	cmp	rsi, rcx
	jbe	.LBB3_273
# %bb.170:
	lea	rsi, [rcx + r10]
	cmp	rsi, rdx
	jbe	.LBB3_273
.LBB3_68:
	xor	esi, esi
.LBB3_276:
	mov	r8, rsi
	not	r8
	test	r10b, 1
	je	.LBB3_278
# %bb.277:
	movsx	edi, byte ptr [rdx + rsi]
	mov	r9d, edi
	sar	r9d, 7
	add	edi, r9d
	xor	edi, r9d
	mov	byte ptr [rcx + rsi], dil
	or	rsi, 1
.LBB3_278:
	add	r8, r10
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_279:                              # =>This Inner Loop Header: Depth=1
	movsx	edi, byte ptr [rdx + rsi]
	mov	eax, edi
	sar	eax, 7
	add	edi, eax
	xor	edi, eax
	mov	byte ptr [rcx + rsi], dil
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	edi, eax
	sar	edi, 7
	add	eax, edi
	xor	eax, edi
	mov	byte ptr [rcx + rsi + 1], al
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB3_279
	jmp	.LBB3_623
.LBB3_69:
	cmp	edi, 7
	je	.LBB3_118
# %bb.70:
	cmp	edi, 8
	jne	.LBB3_623
# %bb.71:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.72:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_73
# %bb.172:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_280
# %bb.173:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_280
.LBB3_73:
	xor	esi, esi
.LBB3_472:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_474
	.p2align	4, 0x90
.LBB3_473:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_473
.LBB3_474:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_475:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_475
	jmp	.LBB3_623
.LBB3_74:
	cmp	edi, 2
	je	.LBB3_148
# %bb.75:
	cmp	edi, 3
	jne	.LBB3_623
# %bb.76:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.77:
	mov	r11d, r8d
	cmp	r8d, 128
	jb	.LBB3_78
# %bb.216:
	lea	rsi, [rdx + r11]
	cmp	rsi, rcx
	jbe	.LBB3_345
# %bb.217:
	lea	rsi, [rcx + r11]
	cmp	rsi, rdx
	jbe	.LBB3_345
.LBB3_78:
	xor	esi, esi
.LBB3_348:
	mov	r10, rsi
	not	r10
	test	r11b, 1
	je	.LBB3_350
# %bb.349:
	mov	r8b, byte ptr [rdx + rsi]
	test	r8b, r8b
	setne	r9b
	neg	r9b
	test	r8b, r8b
	movzx	r8d, r9b
	mov	edi, 1
	cmovle	edi, r8d
	mov	byte ptr [rcx + rsi], dil
	or	rsi, 1
.LBB3_350:
	add	r10, r11
	je	.LBB3_623
# %bb.351:
	mov	edi, 1
.LBB3_352:                              # =>This Inner Loop Header: Depth=1
	movzx	r8d, byte ptr [rdx + rsi]
	test	r8b, r8b
	setne	al
	neg	al
	test	r8b, r8b
	movzx	eax, al
	cmovg	eax, edi
	mov	byte ptr [rcx + rsi], al
	movzx	r8d, byte ptr [rdx + rsi + 1]
	test	r8b, r8b
	setne	al
	neg	al
	test	r8b, r8b
	movzx	eax, al
	cmovg	eax, edi
	mov	byte ptr [rcx + rsi + 1], al
	add	rsi, 2
	cmp	r11, rsi
	jne	.LBB3_352
	jmp	.LBB3_623
.LBB3_79:
	cmp	edi, 2
	je	.LBB3_151
# %bb.80:
	cmp	edi, 3
	jne	.LBB3_623
# %bb.81:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.82:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB3_83
# %bb.219:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_353
# %bb.220:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_353
.LBB3_83:
	xor	esi, esi
.LBB3_558:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_560
.LBB3_559:                              # =>This Inner Loop Header: Depth=1
	movzx	r10d, byte ptr [rdx + rsi]
	xor	eax, eax
	sub	al, r10b
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_559
.LBB3_560:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_561:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	xor	edi, edi
	sub	dil, al
	mov	byte ptr [rcx + rsi + 3], dil
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_561
	jmp	.LBB3_623
.LBB3_84:
	cmp	edi, 7
	je	.LBB3_154
# %bb.85:
	cmp	edi, 8
	jne	.LBB3_623
# %bb.86:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.87:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_88
# %bb.222:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_356
# %bb.223:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_356
.LBB3_88:
	xor	esi, esi
.LBB3_359:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_361
.LBB3_360:                              # =>This Inner Loop Header: Depth=1
	xor	edi, edi
	cmp	qword ptr [rdx + 8*rsi], 0
	setne	dil
	mov	qword ptr [rcx + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_360
.LBB3_361:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_362:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 8], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 16], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 24], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_362
	jmp	.LBB3_623
.LBB3_89:
	cmp	edi, 7
	je	.LBB3_157
# %bb.90:
	cmp	edi, 8
	jne	.LBB3_623
# %bb.91:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.92:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB3_225
# %bb.93:
	xor	edx, edx
	jmp	.LBB3_369
.LBB3_94:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.95:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB3_96
# %bb.175:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_283
# %bb.176:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_283
.LBB3_96:
	xor	esi, esi
.LBB3_530:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_532
	.p2align	4, 0x90
.LBB3_531:                              # =>This Inner Loop Header: Depth=1
	movzx	r10d, byte ptr [rdx + rsi]
	xor	eax, eax
	sub	al, r10b
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_531
.LBB3_532:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_533:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	xor	edi, edi
	sub	dil, al
	mov	byte ptr [rcx + rsi + 3], dil
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_533
	jmp	.LBB3_623
.LBB3_97:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.98:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_99
# %bb.178:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_286
# %bb.179:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_286
.LBB3_99:
	xor	esi, esi
.LBB3_480:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_482
	.p2align	4, 0x90
.LBB3_481:                              # =>This Inner Loop Header: Depth=1
	xor	edi, edi
	sub	di, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_481
.LBB3_482:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_483:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_483
	jmp	.LBB3_623
.LBB3_100:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.101:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_102
# %bb.181:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_289
# %bb.182:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_289
.LBB3_102:
	xor	esi, esi
.LBB3_448:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_450
	.p2align	4, 0x90
.LBB3_449:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_449
.LBB3_450:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_451:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_451
	jmp	.LBB3_623
.LBB3_103:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.104:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_105
# %bb.184:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_291
# %bb.185:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_291
.LBB3_105:
	xor	esi, esi
.LBB3_488:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_490
# %bb.489:
	movsx	edi, word ptr [rdx + 2*rsi]
	mov	r8d, edi
	sar	r8d, 15
	add	edi, r8d
	xor	edi, r8d
	mov	word ptr [rcx + 2*rsi], di
	or	rsi, 1
.LBB3_490:
	add	rax, r9
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_491:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	mov	edi, eax
	sar	edi, 15
	add	eax, edi
	xor	eax, edi
	mov	word ptr [rcx + 2*rsi], ax
	movsx	eax, word ptr [rdx + 2*rsi + 2]
	mov	edi, eax
	sar	edi, 15
	add	eax, edi
	xor	eax, edi
	mov	word ptr [rcx + 2*rsi + 2], ax
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_491
	jmp	.LBB3_623
.LBB3_106:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.107:
	mov	r10d, r8d
	cmp	r8d, 16
	jb	.LBB3_108
# %bb.187:
	lea	rsi, [rdx + 8*r10]
	cmp	rsi, rcx
	jbe	.LBB3_294
# %bb.188:
	lea	rsi, [rcx + 8*r10]
	cmp	rsi, rdx
	jbe	.LBB3_294
.LBB3_108:
	xor	esi, esi
.LBB3_297:
	mov	r9, rsi
	not	r9
	test	r10b, 1
	je	.LBB3_299
# %bb.298:
	mov	r8, qword ptr [rdx + 8*rsi]
	mov	rdi, r8
	neg	rdi
	cmovl	rdi, r8
	mov	qword ptr [rcx + 8*rsi], rdi
	or	rsi, 1
.LBB3_299:
	add	r9, r10
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_300:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	rdi, rax
	neg	rdi
	cmovl	rdi, rax
	mov	qword ptr [rcx + 8*rsi], rdi
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	rdi, rax
	neg	rdi
	cmovl	rdi, rax
	mov	qword ptr [rcx + 8*rsi + 8], rdi
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB3_300
	jmp	.LBB3_623
.LBB3_109:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.110:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_111
# %bb.190:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_301
# %bb.191:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_301
.LBB3_111:
	xor	esi, esi
.LBB3_496:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_499
# %bb.497:
	mov	r10d, 2147483647
	.p2align	4, 0x90
.LBB3_498:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	and	eax, r10d
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_498
.LBB3_499:
	cmp	r8, 3
	jb	.LBB3_623
# %bb.500:
	mov	eax, 2147483647
	.p2align	4, 0x90
.LBB3_501:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rdx + 4*rsi]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi], edi
	mov	edi, dword ptr [rdx + 4*rsi + 4]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 4], edi
	mov	edi, dword ptr [rdx + 4*rsi + 8]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 8], edi
	mov	edi, dword ptr [rdx + 4*rsi + 12]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 12], edi
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_501
	jmp	.LBB3_623
.LBB3_112:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.113:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_114
# %bb.193:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_304
# %bb.194:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_304
.LBB3_114:
	xor	esi, esi
.LBB3_506:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_508
	.p2align	4, 0x90
.LBB3_507:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_507
.LBB3_508:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_509:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_509
	jmp	.LBB3_623
.LBB3_115:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.116:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB3_117
# %bb.196:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_307
# %bb.197:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_307
.LBB3_117:
	xor	esi, esi
.LBB3_514:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_516
	.p2align	4, 0x90
.LBB3_515:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_515
.LBB3_516:
	cmp	r8, 3
	jb	.LBB3_623
	.p2align	4, 0x90
.LBB3_517:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_517
	jmp	.LBB3_623
.LBB3_118:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.119:
	mov	r10d, r8d
	cmp	r8d, 32
	jb	.LBB3_120
# %bb.199:
	lea	rsi, [rdx + 4*r10]
	cmp	rsi, rcx
	jbe	.LBB3_310
# %bb.200:
	lea	rsi, [rcx + 4*r10]
	cmp	rsi, rdx
	jbe	.LBB3_310
.LBB3_120:
	xor	esi, esi
.LBB3_313:
	mov	r9, rsi
	not	r9
	test	r10b, 1
	je	.LBB3_315
# %bb.314:
	mov	r8d, dword ptr [rdx + 4*rsi]
	mov	edi, r8d
	neg	edi
	cmovl	edi, r8d
	mov	dword ptr [rcx + 4*rsi], edi
	or	rsi, 1
.LBB3_315:
	add	r9, r10
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_316:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	edi, eax
	neg	edi
	cmovl	edi, eax
	mov	dword ptr [rcx + 4*rsi], edi
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	edi, eax
	neg	edi
	cmovl	edi, eax
	mov	dword ptr [rcx + 4*rsi + 4], edi
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB3_316
	jmp	.LBB3_623
.LBB3_121:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.122:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_123
# %bb.227:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_370
# %bb.228:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_370
.LBB3_123:
	xor	esi, esi
.LBB3_566:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_568
.LBB3_567:                              # =>This Inner Loop Header: Depth=1
	xor	edi, edi
	cmp	word ptr [rdx + 2*rsi], 0
	setne	dil
	mov	word ptr [rcx + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_567
.LBB3_568:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_569:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi], 0
	setne	al
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 2], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 4], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 6], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_569
	jmp	.LBB3_623
.LBB3_124:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.125:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_126
# %bb.230:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_373
# %bb.231:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_373
.LBB3_126:
	xor	esi, esi
.LBB3_574:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_576
# %bb.575:
	movzx	r8d, word ptr [rdx + 2*rsi]
	xor	r10d, r10d
	test	r8w, r8w
	setne	r10b
	neg	r10d
	test	r8w, r8w
	mov	edi, 1
	cmovle	edi, r10d
	mov	word ptr [rcx + 2*rsi], di
	or	rsi, 1
.LBB3_576:
	add	rax, r9
	je	.LBB3_623
# %bb.577:
	mov	r8d, 1
.LBB3_578:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, r8d
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	xor	edi, edi
	test	ax, ax
	setne	dil
	neg	edi
	test	ax, ax
	cmovg	edi, r8d
	mov	word ptr [rcx + 2*rsi + 2], di
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_578
	jmp	.LBB3_623
.LBB3_127:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.128:
	mov	r9d, r8d
	cmp	r8d, 64
	jae	.LBB3_233
# %bb.129:
	xor	edx, edx
	jmp	.LBB3_382
.LBB3_130:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.131:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_132
# %bb.235:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_383
# %bb.236:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_383
.LBB3_132:
	xor	esi, esi
.LBB3_583:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_585
.LBB3_584:                              # =>This Inner Loop Header: Depth=1
	xor	edi, edi
	sub	di, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_584
.LBB3_585:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_586:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_586
	jmp	.LBB3_623
.LBB3_133:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.134:
	mov	r11d, r8d
	cmp	r8d, 16
	jb	.LBB3_135
# %bb.238:
	lea	rsi, [rdx + 8*r11]
	cmp	rsi, rcx
	jbe	.LBB3_386
# %bb.239:
	lea	rsi, [rcx + 8*r11]
	cmp	rsi, rdx
	jbe	.LBB3_386
.LBB3_135:
	xor	esi, esi
.LBB3_389:
	mov	r10, rsi
	not	r10
	test	r11b, 1
	je	.LBB3_391
# %bb.390:
	mov	r8, qword ptr [rdx + 8*rsi]
	xor	r9d, r9d
	test	r8, r8
	setne	r9b
	neg	r9
	test	r8, r8
	mov	edi, 1
	cmovle	rdi, r9
	mov	qword ptr [rcx + 8*rsi], rdi
	or	rsi, 1
.LBB3_391:
	add	r10, r11
	je	.LBB3_623
# %bb.392:
	mov	r8d, 1
.LBB3_393:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	xor	edi, edi
	test	rax, rax
	setne	dil
	neg	rdi
	test	rax, rax
	cmovg	rdi, r8
	mov	qword ptr [rcx + 8*rsi], rdi
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	xor	edi, edi
	test	rax, rax
	setne	dil
	neg	rdi
	test	rax, rax
	cmovg	rdi, r8
	mov	qword ptr [rcx + 8*rsi + 8], rdi
	add	rsi, 2
	cmp	r11, rsi
	jne	.LBB3_393
	jmp	.LBB3_623
.LBB3_136:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.137:
	mov	eax, r8d
	cmp	r8d, 32
	jb	.LBB3_138
# %bb.241:
	lea	rsi, [rdx + 4*rax]
	cmp	rsi, rcx
	jbe	.LBB3_394
# %bb.242:
	lea	rsi, [rcx + 4*rax]
	cmp	rsi, rdx
	jbe	.LBB3_394
.LBB3_138:
	xor	esi, esi
.LBB3_397:
	mov	r8, rsi
	not	r8
	test	al, 1
	je	.LBB3_401
# %bb.398:
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vucomiss	xmm0, xmm0
	jp	.LBB3_400
# %bb.399:
	vmovmskps	edi, xmm0
	and	edi, 1
	neg	edi
	or	edi, 1
	vcvtsi2ss	xmm1, xmm15, edi
	vxorps	xmm2, xmm2, xmm2
	vcmpeqss	xmm0, xmm0, xmm2
	vandnps	xmm0, xmm0, xmm1
.LBB3_400:
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	or	rsi, 1
.LBB3_401:
	add	r8, rax
	je	.LBB3_623
# %bb.402:
	vxorps	xmm0, xmm0, xmm0
.LBB3_403:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB3_405
# %bb.404:                              #   in Loop: Header=BB3_403 Depth=1
	vmovmskps	edi, xmm1
	and	edi, 1
	neg	edi
	or	edi, 1
	vcvtsi2ss	xmm2, xmm15, edi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB3_405:                              #   in Loop: Header=BB3_403 Depth=1
	vmovss	dword ptr [rcx + 4*rsi], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB3_407
# %bb.406:                              #   in Loop: Header=BB3_403 Depth=1
	vmovmskps	edi, xmm1
	and	edi, 1
	neg	edi
	or	edi, 1
	vcvtsi2ss	xmm2, xmm15, edi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB3_407:                              #   in Loop: Header=BB3_403 Depth=1
	vmovss	dword ptr [rcx + 4*rsi + 4], xmm1
	add	rsi, 2
	cmp	rax, rsi
	jne	.LBB3_403
	jmp	.LBB3_623
.LBB3_139:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.140:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_141
# %bb.244:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_408
# %bb.245:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_408
.LBB3_141:
	xor	esi, esi
.LBB3_591:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_593
.LBB3_592:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_592
.LBB3_593:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_594:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_594
	jmp	.LBB3_623
.LBB3_142:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.143:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_144
# %bb.247:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_411
# %bb.248:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_411
.LBB3_144:
	xor	esi, esi
.LBB3_599:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_602
# %bb.600:
	vbroadcastss	xmm0, dword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_601:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_601
.LBB3_602:
	cmp	rax, 3
	jb	.LBB3_623
# %bb.603:
	vbroadcastss	xmm0, dword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_604:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 4], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 8] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 8], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 12] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 12], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_604
	jmp	.LBB3_623
.LBB3_145:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.146:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_147
# %bb.250:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_414
# %bb.251:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_414
.LBB3_147:
	xor	esi, esi
.LBB3_609:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_612
# %bb.610:
	vbroadcastss	xmm0, dword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_611:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_611
.LBB3_612:
	cmp	rax, 3
	jb	.LBB3_623
# %bb.613:
	vbroadcastss	xmm0, dword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_614:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 4], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 8] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 8], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rsi + 12] # xmm1 = mem[0],zero,zero,zero
	vxorpd	xmm1, xmm1, xmm0
	vmovss	dword ptr [rcx + 4*rsi + 12], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_614
	jmp	.LBB3_623
.LBB3_148:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.149:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB3_150
# %bb.253:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_417
# %bb.254:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_417
.LBB3_150:
	xor	esi, esi
.LBB3_420:
	mov	rdi, rsi
	not	rdi
	add	rdi, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_422
.LBB3_421:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rdx + rsi], 0
	setne	byte ptr [rcx + rsi]
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_421
.LBB3_422:
	cmp	rdi, 3
	jb	.LBB3_623
.LBB3_423:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rdx + rsi], 0
	setne	byte ptr [rcx + rsi]
	cmp	byte ptr [rdx + rsi + 1], 0
	setne	byte ptr [rcx + rsi + 1]
	cmp	byte ptr [rdx + rsi + 2], 0
	setne	byte ptr [rcx + rsi + 2]
	cmp	byte ptr [rdx + rsi + 3], 0
	setne	byte ptr [rcx + rsi + 3]
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_423
	jmp	.LBB3_623
.LBB3_151:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.152:
	mov	r9d, r8d
	cmp	r8d, 128
	jae	.LBB3_256
# %bb.153:
	xor	edx, edx
	jmp	.LBB3_430
.LBB3_154:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.155:
	mov	r11d, r8d
	cmp	r8d, 32
	jb	.LBB3_156
# %bb.258:
	lea	rsi, [rdx + 4*r11]
	cmp	rsi, rcx
	jbe	.LBB3_431
# %bb.259:
	lea	rsi, [rcx + 4*r11]
	cmp	rsi, rdx
	jbe	.LBB3_431
.LBB3_156:
	xor	esi, esi
.LBB3_434:
	mov	r10, rsi
	not	r10
	test	r11b, 1
	je	.LBB3_436
# %bb.435:
	mov	r8d, dword ptr [rdx + 4*rsi]
	xor	r9d, r9d
	test	r8d, r8d
	setne	r9b
	neg	r9d
	test	r8d, r8d
	mov	edi, 1
	cmovle	edi, r9d
	mov	dword ptr [rcx + 4*rsi], edi
	or	rsi, 1
.LBB3_436:
	add	r10, r11
	je	.LBB3_623
# %bb.437:
	mov	r8d, 1
.LBB3_438:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	xor	edi, edi
	test	eax, eax
	setne	dil
	neg	edi
	test	eax, eax
	cmovg	edi, r8d
	mov	dword ptr [rcx + 4*rsi], edi
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	xor	edi, edi
	test	eax, eax
	setne	dil
	neg	edi
	test	eax, eax
	cmovg	edi, r8d
	mov	dword ptr [rcx + 4*rsi + 4], edi
	add	rsi, 2
	cmp	r11, rsi
	jne	.LBB3_438
	jmp	.LBB3_623
.LBB3_157:
	test	r8d, r8d
	jle	.LBB3_623
# %bb.158:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_159
# %bb.261:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_439
# %bb.262:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_439
.LBB3_159:
	xor	esi, esi
.LBB3_619:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_621
.LBB3_620:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_620
.LBB3_621:
	cmp	r8, 3
	jb	.LBB3_623
.LBB3_622:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_622
	jmp	.LBB3_623
.LBB3_264:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_518
# %bb.265:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_266:                              # =>This Inner Loop Header: Depth=1
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpsubd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm4
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vpsubd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_266
	jmp	.LBB3_519
.LBB3_267:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_452
# %bb.268:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_269:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_269
	jmp	.LBB3_453
.LBB3_205:
	mov	edx, r9d
	and	edx, -32
	lea	rax, [rdx - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	esi, edi
	and	esi, 3
	cmp	rax, 96
	jae	.LBB3_324
# %bb.206:
	xor	eax, eax
	jmp	.LBB3_326
.LBB3_270:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_460
# %bb.271:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_8] # ymm0 = [9223372036854775807,9223372036854775807,9223372036854775807,9223372036854775807]
.LBB3_272:                              # =>This Inner Loop Header: Depth=1
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vandpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vandpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_272
	jmp	.LBB3_461
.LBB3_273:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI3_11] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB3_274:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbd	ymm1, qword ptr [rdx + rdi]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 8]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 16]
	vpmovsxbd	ymm4, qword ptr [rdx + rdi + 24]
	vpsrad	ymm5, ymm1, 7
	vpsrad	ymm6, ymm2, 7
	vpsrad	ymm7, ymm3, 7
	vpsrad	ymm8, ymm4, 7
	vpaddd	ymm1, ymm5, ymm1
	vpaddd	ymm2, ymm6, ymm2
	vpaddd	ymm3, ymm7, ymm3
	vpaddd	ymm4, ymm8, ymm4
	vpxor	ymm1, ymm1, ymm5
	vpxor	ymm2, ymm2, ymm6
	vpxor	ymm3, ymm3, ymm7
	vpxor	ymm4, ymm8, ymm4
	vextracti128	xmm5, ymm1, 1
	vpshufb	xmm5, xmm5, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm5        # xmm1 = xmm1[0],xmm5[0],xmm1[1],xmm5[1]
	vextracti128	xmm5, ymm2, 1
	vpshufb	xmm5, xmm5, xmm0
	vpshufb	xmm2, xmm2, xmm0
	vpunpckldq	xmm2, xmm2, xmm5        # xmm2 = xmm2[0],xmm5[0],xmm2[1],xmm5[1]
	vextracti128	xmm5, ymm3, 1
	vpshufb	xmm5, xmm5, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm3, xmm3, xmm5        # xmm3 = xmm3[0],xmm5[0],xmm3[1],xmm5[1]
	vextracti128	xmm5, ymm4, 1
	vpshufb	xmm5, xmm5, xmm0
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0],xmm4[1],xmm5[1]
	vinserti128	ymm3, ymm3, xmm4, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB3_274
# %bb.275:
	cmp	rsi, r10
	je	.LBB3_623
	jmp	.LBB3_276
.LBB3_280:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_468
# %bb.281:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_282:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_282
	jmp	.LBB3_469
.LBB3_225:
	mov	edx, r9d
	and	edx, -16
	lea	rax, [rdx - 16]
	mov	rdi, rax
	shr	rdi, 4
	add	rdi, 1
	mov	esi, edi
	and	esi, 3
	cmp	rax, 48
	jae	.LBB3_363
# %bb.226:
	xor	eax, eax
	jmp	.LBB3_365
.LBB3_283:
	mov	esi, r9d
	and	esi, -128
	lea	rax, [rsi - 128]
	mov	r8, rax
	shr	r8, 7
	add	r8, 1
	test	rax, rax
	je	.LBB3_526
# %bb.284:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_285:                              # =>This Inner Loop Header: Depth=1
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpsubb	ymm4, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm4
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi + 128]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 160]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 192]
	vpsubb	ymm4, ymm0, ymmword ptr [rdx + rdi + 224]
	vmovdqu	ymmword ptr [rcx + rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 224], ymm4
	add	rdi, 256
	add	rax, 2
	jne	.LBB3_285
	jmp	.LBB3_527
.LBB3_286:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_476
# %bb.287:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_288:                              # =>This Inner Loop Header: Depth=1
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpsubw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm2
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vpsubw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_288
	jmp	.LBB3_477
.LBB3_289:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB3_442
# %bb.290:
	xor	eax, eax
	jmp	.LBB3_444
.LBB3_291:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_484
# %bb.292:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI3_10] # ymm0 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
.LBB3_293:                              # =>This Inner Loop Header: Depth=1
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 16]
	vpsrad	ymm3, ymm2, 15
	vpsrad	ymm4, ymm1, 15
	vpaddd	ymm1, ymm4, ymm1
	vpaddd	ymm2, ymm3, ymm2
	vpxor	ymm2, ymm2, ymm3
	vpxor	ymm1, ymm1, ymm4
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm1
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 48]
	vpsrad	ymm3, ymm2, 15
	vpsrad	ymm4, ymm1, 15
	vpaddd	ymm1, ymm4, ymm1
	vpaddd	ymm2, ymm3, ymm2
	vpxor	ymm2, ymm2, ymm3
	vpxor	ymm1, ymm1, ymm4
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_293
	jmp	.LBB3_485
.LBB3_294:
	mov	esi, r10d
	and	esi, -16
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_295:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 64]
	vpsubq	ymm4, ymm0, ymm1
	vblendvpd	ymm1, ymm1, ymm4, ymm1
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 96]
	vpsubq	ymm5, ymm0, ymm2
	vblendvpd	ymm2, ymm2, ymm5, ymm2
	vpsubq	ymm5, ymm0, ymm3
	vblendvpd	ymm3, ymm3, ymm5, ymm3
	vpsubq	ymm5, ymm0, ymm4
	vblendvpd	ymm4, ymm4, ymm5, ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm4
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB3_295
# %bb.296:
	cmp	rsi, r10
	je	.LBB3_623
	jmp	.LBB3_297
.LBB3_301:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_492
# %bb.302:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_9] # ymm0 = [2147483647,2147483647,2147483647,2147483647,2147483647,2147483647,2147483647,2147483647]
.LBB3_303:                              # =>This Inner Loop Header: Depth=1
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vandpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm4
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vandpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_303
	jmp	.LBB3_493
.LBB3_304:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_502
# %bb.305:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_306:                              # =>This Inner Loop Header: Depth=1
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpsubq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vpsubq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_306
	jmp	.LBB3_503
.LBB3_307:
	mov	esi, r9d
	and	esi, -128
	lea	rax, [rsi - 128]
	mov	r8, rax
	shr	r8, 7
	add	r8, 1
	test	rax, rax
	je	.LBB3_510
# %bb.308:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_309:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + rdi]
	vmovups	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovups	ymmword ptr [rcx + rdi], ymm0
	vmovups	ymmword ptr [rcx + rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 224]
	vmovupd	ymmword ptr [rcx + rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 224], ymm3
	add	rdi, 256
	add	rax, 2
	jne	.LBB3_309
	jmp	.LBB3_511
.LBB3_310:
	mov	esi, r10d
	and	esi, -32
	xor	edi, edi
.LBB3_311:                              # =>This Inner Loop Header: Depth=1
	vpabsd	ymm0, ymmword ptr [rdx + 4*rdi]
	vpabsd	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vpabsd	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vpabsd	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB3_311
# %bb.312:
	cmp	rsi, r10
	je	.LBB3_623
	jmp	.LBB3_313
.LBB3_233:
	mov	edx, r9d
	and	edx, -64
	lea	rax, [rdx - 64]
	mov	rdi, rax
	shr	rdi, 6
	add	rdi, 1
	mov	esi, edi
	and	esi, 3
	cmp	rax, 192
	jae	.LBB3_376
# %bb.234:
	xor	eax, eax
	jmp	.LBB3_378
.LBB3_256:
	mov	edx, r9d
	and	edx, -128
	lea	rax, [rdx - 128]
	mov	rdi, rax
	shr	rdi, 7
	add	rdi, 1
	mov	esi, edi
	and	esi, 3
	cmp	rax, 384
	jae	.LBB3_424
# %bb.257:
	xor	eax, eax
	jmp	.LBB3_426
.LBB3_317:
	mov	esi, r9d
	and	esi, -32
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI3_3] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB3_318:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpcmpeqd	ymm5, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm4
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm5
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB3_318
# %bb.319:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_320
.LBB3_331:
	mov	esi, eax
	and	esi, -16
	xor	edi, edi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI3_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI3_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB3_332:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm4, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm5, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm6, ymmword ptr [rdx + 8*rdi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm5
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm6
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB3_332
# %bb.333:
	cmp	rsi, rax
	je	.LBB3_623
	jmp	.LBB3_334
.LBB3_339:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_534
# %bb.340:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_341:                              # =>This Inner Loop Header: Depth=1
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_341
	jmp	.LBB3_535
.LBB3_342:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_544
# %bb.343:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_344:                              # =>This Inner Loop Header: Depth=1
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_344
	jmp	.LBB3_545
.LBB3_345:
	mov	esi, r11d
	and	esi, -128
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI3_6] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_346:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + rdi]
	vmovdqu	ymm4, ymmword ptr [rdx + rdi + 32]
	vmovdqu	ymm5, ymmword ptr [rdx + rdi + 64]
	vmovdqu	ymm6, ymmword ptr [rdx + rdi + 96]
	vpcmpeqb	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqb	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqb	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqb	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtb	ymm3, ymm2, ymm3
	vpcmpgtb	ymm4, ymm2, ymm4
	vpcmpgtb	ymm5, ymm2, ymm5
	vpcmpgtb	ymm6, ymm2, ymm6
	vpblendvb	ymm3, ymm2, ymm7, ymm3
	vpblendvb	ymm4, ymm2, ymm8, ymm4
	vpblendvb	ymm5, ymm2, ymm9, ymm5
	vpblendvb	ymm6, ymm2, ymm10, ymm6
	vmovdqu	ymmword ptr [rcx + rdi], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm4
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm5
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm6
	sub	rdi, -128
	cmp	rsi, rdi
	jne	.LBB3_346
# %bb.347:
	cmp	rsi, r11
	je	.LBB3_623
	jmp	.LBB3_348
.LBB3_353:
	mov	esi, r9d
	and	esi, -128
	lea	rax, [rsi - 128]
	mov	r8, rax
	shr	r8, 7
	add	r8, 1
	test	rax, rax
	je	.LBB3_554
# %bb.354:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_355:                              # =>This Inner Loop Header: Depth=1
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpsubb	ymm4, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm4
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi + 128]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 160]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 192]
	vpsubb	ymm4, ymm0, ymmword ptr [rdx + rdi + 224]
	vmovdqu	ymmword ptr [rcx + rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 224], ymm4
	add	rdi, 256
	add	rax, 2
	jne	.LBB3_355
	jmp	.LBB3_555
.LBB3_356:
	mov	esi, r9d
	and	esi, -16
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastq	ymm1, qword ptr [rip + .LCPI3_4] # ymm1 = [1,1,1,1]
.LBB3_357:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm4
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm5
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB3_357
# %bb.358:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_359
.LBB3_370:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_562
# %bb.371:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vmovdqa	ymm1, ymmword ptr [rip + .LCPI3_5] # ymm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_372:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqw	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vpandn	ymm3, ymm3, ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm3
	vpcmpeqw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqw	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vpandn	ymm3, ymm3, ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_372
	jmp	.LBB3_563
.LBB3_373:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_570
# %bb.374:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI3_5] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_375:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + 2*rdi]
	vmovdqu	ymm4, ymmword ptr [rdx + 2*rdi + 32]
	vpcmpeqw	ymm5, ymm3, ymm0
	vpxor	ymm5, ymm5, ymm1
	vpcmpeqw	ymm6, ymm4, ymm0
	vpxor	ymm6, ymm6, ymm1
	vpcmpgtw	ymm3, ymm2, ymm3
	vpcmpgtw	ymm4, ymm2, ymm4
	vpblendvb	ymm3, ymm2, ymm5, ymm3
	vpblendvb	ymm4, ymm2, ymm6, ymm4
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm3
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm4
	vmovdqu	ymm3, ymmword ptr [rdx + 2*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 2*rdi + 96]
	vpcmpeqw	ymm5, ymm3, ymm0
	vpxor	ymm5, ymm5, ymm1
	vpcmpeqw	ymm6, ymm4, ymm0
	vpxor	ymm6, ymm6, ymm1
	vpcmpgtw	ymm3, ymm2, ymm3
	vpcmpgtw	ymm4, ymm2, ymm4
	vpblendvb	ymm3, ymm2, ymm5, ymm3
	vpblendvb	ymm4, ymm2, ymm6, ymm4
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_375
	jmp	.LBB3_571
.LBB3_383:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_579
# %bb.384:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_385:                              # =>This Inner Loop Header: Depth=1
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpsubw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm2
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vpsubw	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm2
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_385
	jmp	.LBB3_580
.LBB3_386:
	mov	esi, r11d
	and	esi, -16
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI3_4] # ymm2 = [1,1,1,1]
.LBB3_387:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm6, ymmword ptr [rdx + 8*rdi + 96]
	vpcmpeqq	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqq	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqq	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqq	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtq	ymm3, ymm2, ymm3
	vpcmpgtq	ymm4, ymm2, ymm4
	vpcmpgtq	ymm5, ymm2, ymm5
	vpcmpgtq	ymm6, ymm2, ymm6
	vblendvpd	ymm3, ymm2, ymm7, ymm3
	vblendvpd	ymm4, ymm2, ymm8, ymm4
	vblendvpd	ymm5, ymm2, ymm9, ymm5
	vblendvpd	ymm6, ymm2, ymm10, ymm6
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm5
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm6
	add	rdi, 16
	cmp	rsi, rdi
	jne	.LBB3_387
# %bb.388:
	cmp	rsi, r11
	je	.LBB3_623
	jmp	.LBB3_389
.LBB3_394:
	mov	esi, eax
	and	esi, -32
	xor	edi, edi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI3_3] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB3_395:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm4, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm5, ymmword ptr [rdx + 4*rdi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vandps	ymm13, ymm14, ymm13
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vblendvps	ymm5, ymm5, ymm13, ymm9
	vmovups	ymmword ptr [rcx + 4*rdi], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm4
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm5
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB3_395
# %bb.396:
	cmp	rsi, rax
	je	.LBB3_623
	jmp	.LBB3_397
.LBB3_408:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_587
# %bb.409:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_410:                              # =>This Inner Loop Header: Depth=1
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpsubq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 160]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 192]
	vpsubq	ymm4, ymm0, ymmword ptr [rdx + 8*rdi + 224]
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_410
	jmp	.LBB3_588
.LBB3_411:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_595
# %bb.412:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_7] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_413:                              # =>This Inner Loop Header: Depth=1
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm4
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_413
	jmp	.LBB3_596
.LBB3_414:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_605
# %bb.415:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_7] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_416:                              # =>This Inner Loop Header: Depth=1
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm4
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vxorpd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_416
	jmp	.LBB3_606
.LBB3_417:
	mov	esi, r9d
	and	esi, -128
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vmovdqa	ymm1, ymmword ptr [rip + .LCPI3_6] # ymm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_418:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqb	ymm2, ymm0, ymmword ptr [rdx + rdi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqb	ymm3, ymm0, ymmword ptr [rdx + rdi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqb	ymm4, ymm0, ymmword ptr [rdx + rdi + 64]
	vpcmpeqb	ymm5, ymm0, ymmword ptr [rdx + rdi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [rcx + rdi], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm4
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm5
	sub	rdi, -128
	cmp	rsi, rdi
	jne	.LBB3_418
# %bb.419:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_420
.LBB3_431:
	mov	esi, r11d
	and	esi, -32
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI3_3] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB3_432:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm5, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm6, ymmword ptr [rdx + 4*rdi + 96]
	vpcmpeqd	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqd	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqd	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqd	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtd	ymm3, ymm2, ymm3
	vpcmpgtd	ymm4, ymm2, ymm4
	vpcmpgtd	ymm5, ymm2, ymm5
	vpcmpgtd	ymm6, ymm2, ymm6
	vblendvps	ymm3, ymm2, ymm7, ymm3
	vblendvps	ymm4, ymm2, ymm8, ymm4
	vblendvps	ymm5, ymm2, ymm9, ymm5
	vblendvps	ymm6, ymm2, ymm10, ymm6
	vmovups	ymmword ptr [rcx + 4*rdi], ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm4
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm5
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm6
	add	rdi, 32
	cmp	rsi, rdi
	jne	.LBB3_432
# %bb.433:
	cmp	rsi, r11
	je	.LBB3_623
	jmp	.LBB3_434
.LBB3_439:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_615
# %bb.440:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB3_441:                              # =>This Inner Loop Header: Depth=1
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpsubd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm4
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 160]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 192]
	vpsubd	ymm4, ymm0, ymmword ptr [rdx + 4*rdi + 224]
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_441
	jmp	.LBB3_616
.LBB3_324:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
	vxorpd	xmm0, xmm0, xmm0
.LBB3_325:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rcx + 4*rax], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 32], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 64], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 96], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 160], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 224], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 256], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 288], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 320], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 352], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 384], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 416], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 448], ymm0
	vmovupd	ymmword ptr [rcx + 4*rax + 480], ymm0
	sub	rax, -128
	add	rdi, 4
	jne	.LBB3_325
.LBB3_326:
	test	rsi, rsi
	je	.LBB3_329
# %bb.327:
	lea	rax, [rcx + 4*rax]
	add	rax, 96
	neg	rsi
	vxorpd	xmm0, xmm0, xmm0
.LBB3_328:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rax - 96], ymm0
	vmovupd	ymmword ptr [rax - 64], ymm0
	vmovupd	ymmword ptr [rax - 32], ymm0
	vmovupd	ymmword ptr [rax], ymm0
	sub	rax, -128
	inc	rsi
	jne	.LBB3_328
.LBB3_329:
	cmp	rdx, r9
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_330:                              # =>This Inner Loop Header: Depth=1
	mov	dword ptr [rcx + 4*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_330
	jmp	.LBB3_623
.LBB3_363:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
	vxorpd	xmm0, xmm0, xmm0
.LBB3_364:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rcx + 8*rax], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 32], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 64], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 96], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 160], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 224], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 256], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 288], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 320], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 352], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 384], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 416], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 448], ymm0
	vmovupd	ymmword ptr [rcx + 8*rax + 480], ymm0
	add	rax, 64
	add	rdi, 4
	jne	.LBB3_364
.LBB3_365:
	test	rsi, rsi
	je	.LBB3_368
# %bb.366:
	lea	rax, [rcx + 8*rax]
	add	rax, 96
	neg	rsi
	vxorpd	xmm0, xmm0, xmm0
.LBB3_367:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rax - 96], ymm0
	vmovupd	ymmword ptr [rax - 64], ymm0
	vmovupd	ymmword ptr [rax - 32], ymm0
	vmovupd	ymmword ptr [rax], ymm0
	sub	rax, -128
	inc	rsi
	jne	.LBB3_367
.LBB3_368:
	cmp	rdx, r9
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_369:                              # =>This Inner Loop Header: Depth=1
	mov	qword ptr [rcx + 8*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_369
	jmp	.LBB3_623
.LBB3_442:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB3_443:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 32]
	vmovups	ymmword ptr [rcx + 2*rax], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 32], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 64]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 96]
	vmovups	ymmword ptr [rcx + 2*rax + 64], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 96], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 128]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 160]
	vmovups	ymmword ptr [rcx + 2*rax + 128], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 160], ymm1
	vmovupd	ymm0, ymmword ptr [rdx + 2*rax + 192]
	vmovupd	ymm1, ymmword ptr [rdx + 2*rax + 224]
	vmovupd	ymmword ptr [rcx + 2*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 224], ymm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB3_443
.LBB3_444:
	test	r8, r8
	je	.LBB3_447
# %bb.445:
	add	rax, rax
	add	rax, 32
	neg	r8
.LBB3_446:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + rax - 32]
	vmovupd	ymm1, ymmword ptr [rdx + rax]
	vmovupd	ymmword ptr [rcx + rax - 32], ymm0
	vmovupd	ymmword ptr [rcx + rax], ymm1
	add	rax, 64
	inc	r8
	jne	.LBB3_446
.LBB3_447:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_448
.LBB3_376:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
	vxorpd	xmm0, xmm0, xmm0
.LBB3_377:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rcx + 2*rax], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 32], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 64], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 96], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 128], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 160], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 224], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 256], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 288], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 320], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 352], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 384], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 416], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 448], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 480], ymm0
	add	rax, 256
	add	rdi, 4
	jne	.LBB3_377
.LBB3_378:
	test	rsi, rsi
	je	.LBB3_381
# %bb.379:
	lea	rax, [rcx + 2*rax]
	add	rax, 96
	neg	rsi
	vxorpd	xmm0, xmm0, xmm0
.LBB3_380:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rax - 96], ymm0
	vmovupd	ymmword ptr [rax - 64], ymm0
	vmovupd	ymmword ptr [rax - 32], ymm0
	vmovupd	ymmword ptr [rax], ymm0
	sub	rax, -128
	inc	rsi
	jne	.LBB3_380
.LBB3_381:
	cmp	rdx, r9
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_382:                              # =>This Inner Loop Header: Depth=1
	mov	word ptr [rcx + 2*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_382
	jmp	.LBB3_623
.LBB3_424:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
	vxorpd	xmm0, xmm0, xmm0
.LBB3_425:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rcx + rax], ymm0
	vmovupd	ymmword ptr [rcx + rax + 32], ymm0
	vmovupd	ymmword ptr [rcx + rax + 64], ymm0
	vmovupd	ymmword ptr [rcx + rax + 96], ymm0
	vmovupd	ymmword ptr [rcx + rax + 128], ymm0
	vmovupd	ymmword ptr [rcx + rax + 160], ymm0
	vmovupd	ymmword ptr [rcx + rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + rax + 224], ymm0
	vmovupd	ymmword ptr [rcx + rax + 256], ymm0
	vmovupd	ymmword ptr [rcx + rax + 288], ymm0
	vmovupd	ymmword ptr [rcx + rax + 320], ymm0
	vmovupd	ymmword ptr [rcx + rax + 352], ymm0
	vmovupd	ymmword ptr [rcx + rax + 384], ymm0
	vmovupd	ymmword ptr [rcx + rax + 416], ymm0
	vmovupd	ymmword ptr [rcx + rax + 448], ymm0
	vmovupd	ymmword ptr [rcx + rax + 480], ymm0
	add	rax, 512
	add	rdi, 4
	jne	.LBB3_425
.LBB3_426:
	test	rsi, rsi
	je	.LBB3_429
# %bb.427:
	add	rax, rcx
	add	rax, 96
	neg	rsi
	vxorpd	xmm0, xmm0, xmm0
.LBB3_428:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymmword ptr [rax - 96], ymm0
	vmovupd	ymmword ptr [rax - 64], ymm0
	vmovupd	ymmword ptr [rax - 32], ymm0
	vmovupd	ymmword ptr [rax], ymm0
	sub	rax, -128
	inc	rsi
	jne	.LBB3_428
.LBB3_429:
	cmp	rdx, r9
	je	.LBB3_623
	.p2align	4, 0x90
.LBB3_430:                              # =>This Inner Loop Header: Depth=1
	mov	byte ptr [rcx + rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_430
	jmp	.LBB3_623
.LBB3_452:
	xor	edi, edi
.LBB3_453:
	test	r8b, 1
	je	.LBB3_455
# %bb.454:
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB3_455:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_456
.LBB3_460:
	xor	edi, edi
.LBB3_461:
	test	r8b, 1
	je	.LBB3_463
# %bb.462:
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_8] # ymm0 = [9223372036854775807,9223372036854775807,9223372036854775807,9223372036854775807]
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vandpd	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm0
.LBB3_463:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_464
.LBB3_468:
	xor	edi, edi
.LBB3_469:
	test	r8b, 1
	je	.LBB3_471
# %bb.470:
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB3_471:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_472
.LBB3_476:
	xor	edi, edi
.LBB3_477:
	test	r8b, 1
	je	.LBB3_479
# %bb.478:
	vpxor	xmm0, xmm0, xmm0
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpsubw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm0
.LBB3_479:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_480
.LBB3_484:
	xor	edi, edi
.LBB3_485:
	test	r8b, 1
	je	.LBB3_487
# %bb.486:
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16]
	vpsrad	ymm2, ymm1, 15
	vpsrad	ymm3, ymm0, 15
	vpaddd	ymm0, ymm3, ymm0
	vpaddd	ymm1, ymm2, ymm1
	vpxor	ymm1, ymm1, ymm2
	vpxor	ymm0, ymm0, ymm3
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI3_10] # ymm2 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
	vpshufb	ymm0, ymm0, ymm2
	vpermq	ymm0, ymm0, 232                 # ymm0 = ymm0[0,2,2,3]
	vpshufb	ymm1, ymm1, ymm2
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
.LBB3_487:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_488
.LBB3_492:
	xor	edi, edi
.LBB3_493:
	test	r8b, 1
	je	.LBB3_495
# %bb.494:
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_9] # ymm0 = [2147483647,2147483647,2147483647,2147483647,2147483647,2147483647,2147483647,2147483647]
	vandpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vandpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vandpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vandpd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm0
.LBB3_495:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_496
.LBB3_502:
	xor	edi, edi
.LBB3_503:
	test	r8b, 1
	je	.LBB3_505
# %bb.504:
	vpxor	xmm0, xmm0, xmm0
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpsubq	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm0
.LBB3_505:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_506
.LBB3_510:
	xor	edi, edi
.LBB3_511:
	test	r8b, 1
	je	.LBB3_513
# %bb.512:
	vmovupd	ymm0, ymmword ptr [rdx + rdi]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovupd	ymmword ptr [rcx + rdi], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 96], ymm3
.LBB3_513:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_514
.LBB3_518:
	xor	edi, edi
.LBB3_519:
	test	r8b, 1
	je	.LBB3_521
# %bb.520:
	vpxor	xmm0, xmm0, xmm0
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpsubd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm0
.LBB3_521:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_522
.LBB3_526:
	xor	edi, edi
.LBB3_527:
	test	r8b, 1
	je	.LBB3_529
# %bb.528:
	vpxor	xmm0, xmm0, xmm0
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpsubb	ymm0, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm0
.LBB3_529:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_530
.LBB3_534:
	xor	edi, edi
.LBB3_535:
	test	r8b, 1
	je	.LBB3_537
# %bb.536:
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vxorpd	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm0
.LBB3_537:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_538
.LBB3_544:
	xor	edi, edi
.LBB3_545:
	test	r8b, 1
	je	.LBB3_547
# %bb.546:
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI3_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vxorpd	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm0
.LBB3_547:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_548
.LBB3_554:
	xor	edi, edi
.LBB3_555:
	test	r8b, 1
	je	.LBB3_557
# %bb.556:
	vpxor	xmm0, xmm0, xmm0
	vpsubb	ymm1, ymm0, ymmword ptr [rdx + rdi]
	vpsubb	ymm2, ymm0, ymmword ptr [rdx + rdi + 32]
	vpsubb	ymm3, ymm0, ymmword ptr [rdx + rdi + 64]
	vpsubb	ymm0, ymm0, ymmword ptr [rdx + rdi + 96]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + rdi + 96], ymm0
.LBB3_557:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_558
.LBB3_562:
	xor	edi, edi
.LBB3_563:
	test	r8b, 1
	je	.LBB3_565
# %bb.564:
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI3_5] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	vpcmpeqw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vpandn	ymm1, ymm1, ymm2
	vpandn	ymm0, ymm0, ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm0
.LBB3_565:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_566
.LBB3_570:
	xor	edi, edi
.LBB3_571:
	test	r8b, 1
	je	.LBB3_573
# %bb.572:
	vmovdqu	ymm0, ymmword ptr [rdx + 2*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rdi + 32]
	vpxor	xmm2, xmm2, xmm2
	vpcmpeqw	ymm3, ymm0, ymm2
	vpcmpeqd	ymm4, ymm4, ymm4
	vpxor	ymm3, ymm3, ymm4
	vpcmpeqw	ymm2, ymm1, ymm2
	vpxor	ymm2, ymm2, ymm4
	vmovdqa	ymm4, ymmword ptr [rip + .LCPI3_5] # ymm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	vpcmpgtw	ymm0, ymm4, ymm0
	vpcmpgtw	ymm1, ymm4, ymm1
	vpblendvb	ymm0, ymm4, ymm3, ymm0
	vpblendvb	ymm1, ymm4, ymm2, ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
.LBB3_573:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_574
.LBB3_579:
	xor	edi, edi
.LBB3_580:
	test	r8b, 1
	je	.LBB3_582
# %bb.581:
	vpxor	xmm0, xmm0, xmm0
	vpsubw	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vpsubw	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm0
.LBB3_582:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_583
.LBB3_587:
	xor	edi, edi
.LBB3_588:
	test	r8b, 1
	je	.LBB3_590
# %bb.589:
	vpxor	xmm0, xmm0, xmm0
	vpsubq	ymm1, ymm0, ymmword ptr [rdx + 8*rdi]
	vpsubq	ymm2, ymm0, ymmword ptr [rdx + 8*rdi + 32]
	vpsubq	ymm3, ymm0, ymmword ptr [rdx + 8*rdi + 64]
	vpsubq	ymm0, ymm0, ymmword ptr [rdx + 8*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm0
.LBB3_590:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_591
.LBB3_595:
	xor	edi, edi
.LBB3_596:
	test	r8b, 1
	je	.LBB3_598
# %bb.597:
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_7] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vxorpd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm0
.LBB3_598:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_599
.LBB3_605:
	xor	edi, edi
.LBB3_606:
	test	r8b, 1
	je	.LBB3_608
# %bb.607:
	vbroadcastss	ymm0, dword ptr [rip + .LCPI3_7] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vxorpd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vxorpd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vxorpd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vxorpd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm0
.LBB3_608:
	cmp	rsi, r9
	je	.LBB3_623
	jmp	.LBB3_609
.LBB3_615:
	xor	edi, edi
.LBB3_616:
	test	r8b, 1
	je	.LBB3_618
# %bb.617:
	vpxor	xmm0, xmm0, xmm0
	vpsubd	ymm1, ymm0, ymmword ptr [rdx + 4*rdi]
	vpsubd	ymm2, ymm0, ymmword ptr [rdx + 4*rdi + 32]
	vpsubd	ymm3, ymm0, ymmword ptr [rdx + 4*rdi + 64]
	vpsubd	ymm0, ymm0, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm3
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm0
.LBB3_618:
	cmp	rsi, r9
	jne	.LBB3_619
.LBB3_623:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end3:
	.size	arithmetic_unary_same_types_avx2, .Lfunc_end3-arithmetic_unary_same_types_avx2
                                        # -- End function
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3                               # -- Begin function arithmetic_unary_diff_type_avx2
.LCPI4_0:
	.quad	0x8000000000000000              # double -0
.LCPI4_1:
	.quad	0x3ff0000000000000              # double 1
.LCPI4_3:
	.quad	0x43e0000000000000              # double 9.2233720368547758E+18
.LCPI4_4:
	.quad	0x41e0000000000000              # double 2147483648
.LCPI4_11:
	.quad	0xbff0000000000000              # double -1
.LCPI4_12:
	.quad	1                               # 0x1
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4
.LCPI4_2:
	.quad	0x8000000000000000              # double -0
	.quad	0x8000000000000000              # double -0
.LCPI4_13:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.zero	2
	.zero	2
	.zero	2
	.zero	2
.LCPI4_14:
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_15:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
.LCPI4_16:
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_18:
	.zero	16,1
	.section	.rodata.cst4,"aM",@progbits,4
	.p2align	2
.LCPI4_5:
	.long	2147483648                      # 0x80000000
.LCPI4_6:
	.long	1                               # 0x1
.LCPI4_7:
	.long	0x5f000000                      # float 9.22337203E+18
.LCPI4_8:
	.long	0x4f000000                      # float 2.14748365E+9
.LCPI4_9:
	.long	0x3f800000                      # float 1
.LCPI4_10:
	.long	0xbf800000                      # float -1
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5
.LCPI4_17:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
.LCPI4_19:
	.zero	32,1
	.text
	.globl	arithmetic_unary_diff_type_avx2
	.p2align	4, 0x90
	.type	arithmetic_unary_diff_type_avx2,@function
arithmetic_unary_diff_type_avx2:        # @arithmetic_unary_diff_type_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	push	r14
	push	rbx
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
	cmp	dl, 20
	jne	.LBB4_938
# %bb.1:
	cmp	edi, 6
	jg	.LBB4_13
# %bb.2:
	cmp	edi, 3
	jle	.LBB4_25
# %bb.3:
	cmp	edi, 4
	je	.LBB4_43
# %bb.4:
	cmp	edi, 5
	je	.LBB4_50
# %bb.5:
	cmp	edi, 6
	jne	.LBB4_938
# %bb.6:
	cmp	esi, 7
	jg	.LBB4_100
# %bb.7:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_168
# %bb.8:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_171
# %bb.9:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.10:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.11:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_12
# %bb.300:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_606
# %bb.301:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_606
.LBB4_12:
	xor	edx, edx
.LBB4_609:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_611
.LBB4_610:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_610
.LBB4_611:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_612:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx + 4], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 4], esi
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx + 8], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 8], esi
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx + 12], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 12], esi
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_612
	jmp	.LBB4_938
.LBB4_13:
	cmp	edi, 8
	jle	.LBB4_34
# %bb.14:
	cmp	edi, 9
	je	.LBB4_57
# %bb.15:
	cmp	edi, 11
	je	.LBB4_64
# %bb.16:
	cmp	edi, 12
	jne	.LBB4_938
# %bb.17:
	cmp	esi, 6
	jg	.LBB4_86
# %bb.18:
	cmp	esi, 3
	jle	.LBB4_148
# %bb.19:
	cmp	esi, 4
	je	.LBB4_240
# %bb.20:
	cmp	esi, 5
	je	.LBB4_243
# %bb.21:
	cmp	esi, 6
	jne	.LBB4_938
# %bb.22:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.23:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_414
# %bb.24:
	xor	edx, edx
	jmp	.LBB4_883
.LBB4_25:
	cmp	edi, 2
	je	.LBB4_72
# %bb.26:
	cmp	edi, 3
	jne	.LBB4_938
# %bb.27:
	cmp	esi, 7
	jg	.LBB4_106
# %bb.28:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_174
# %bb.29:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_177
# %bb.30:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.31:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.32:
	mov	r11d, r9d
	cmp	r9d, 32
	jb	.LBB4_33
# %bb.303:
	lea	rdx, [rcx + r11]
	cmp	rdx, r8
	jbe	.LBB4_613
# %bb.304:
	lea	rdx, [r8 + 4*r11]
	cmp	rdx, rcx
	jbe	.LBB4_613
.LBB4_33:
	xor	edx, edx
.LBB4_616:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_618
# %bb.617:
	mov	r9b, byte ptr [rcx + rdx]
	xor	r10d, r10d
	test	r9b, r9b
	setne	r10b
	neg	r10d
	test	r9b, r9b
	mov	edi, 1
	cmovle	edi, r10d
	mov	dword ptr [r8 + 4*rdx], edi
	or	rdx, 1
.LBB4_618:
	add	rsi, r11
	je	.LBB4_938
# %bb.619:
	mov	esi, 1
.LBB4_620:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx], edi
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx + 4], edi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_620
	jmp	.LBB4_938
.LBB4_34:
	cmp	edi, 7
	je	.LBB4_79
# %bb.35:
	cmp	edi, 8
	jne	.LBB4_938
# %bb.36:
	cmp	esi, 7
	jg	.LBB4_112
# %bb.37:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_180
# %bb.38:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_183
# %bb.39:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.40:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.41:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_306
# %bb.42:
	xor	edx, edx
	jmp	.LBB4_309
.LBB4_43:
	cmp	esi, 7
	jg	.LBB4_118
# %bb.44:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_186
# %bb.45:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_189
# %bb.46:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.47:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.48:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_310
# %bb.49:
	xor	edx, edx
	jmp	.LBB4_313
.LBB4_50:
	cmp	esi, 7
	jg	.LBB4_124
# %bb.51:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_192
# %bb.52:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_195
# %bb.53:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.54:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.55:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB4_314
# %bb.56:
	xor	edx, edx
	jmp	.LBB4_317
.LBB4_57:
	cmp	esi, 7
	jg	.LBB4_130
# %bb.58:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_198
# %bb.59:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_201
# %bb.60:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.61:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.62:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB4_319
# %bb.63:
	xor	edx, edx
	jmp	.LBB4_322
.LBB4_64:
	cmp	esi, 6
	jg	.LBB4_93
# %bb.65:
	cmp	esi, 3
	jle	.LBB4_153
# %bb.66:
	cmp	esi, 4
	je	.LBB4_246
# %bb.67:
	cmp	esi, 5
	je	.LBB4_249
# %bb.68:
	cmp	esi, 6
	jne	.LBB4_938
# %bb.69:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.70:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_417
# %bb.71:
	xor	edx, edx
	jmp	.LBB4_889
.LBB4_72:
	cmp	esi, 7
	jg	.LBB4_136
# %bb.73:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_204
# %bb.74:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_207
# %bb.75:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.76:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.77:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_78
# %bb.324:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_621
# %bb.325:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_621
.LBB4_78:
	xor	edx, edx
.LBB4_624:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_626
.LBB4_625:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_625
.LBB4_626:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_627:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 4], esi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 8], esi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx + 12], esi
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_627
	jmp	.LBB4_938
.LBB4_79:
	cmp	esi, 7
	jg	.LBB4_142
# %bb.80:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_210
# %bb.81:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_213
# %bb.82:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_938
# %bb.83:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.84:
	mov	r11d, r9d
	cmp	r9d, 32
	jb	.LBB4_85
# %bb.327:
	lea	rdx, [rcx + 4*r11]
	cmp	rdx, r8
	jbe	.LBB4_628
# %bb.328:
	lea	rdx, [r8 + 4*r11]
	cmp	rdx, rcx
	jbe	.LBB4_628
.LBB4_85:
	xor	edx, edx
.LBB4_631:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_633
# %bb.632:
	mov	r9d, dword ptr [rcx + 4*rdx]
	xor	r10d, r10d
	test	r9d, r9d
	setne	r10b
	neg	r10d
	test	r9d, r9d
	mov	edi, 1
	cmovle	edi, r10d
	mov	dword ptr [r8 + 4*rdx], edi
	or	rdx, 1
.LBB4_633:
	add	rsi, r11
	je	.LBB4_938
# %bb.634:
	mov	esi, 1
.LBB4_635:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	eax
	test	edi, edi
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	mov	eax, dword ptr [rcx + 4*rdx + 4]
	xor	edi, edi
	test	eax, eax
	setne	dil
	neg	edi
	test	eax, eax
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx + 4], edi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_635
	jmp	.LBB4_938
.LBB4_86:
	cmp	esi, 8
	jle	.LBB4_158
# %bb.87:
	cmp	esi, 9
	je	.LBB4_252
# %bb.88:
	cmp	esi, 11
	je	.LBB4_255
# %bb.89:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.90:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.91:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_92
# %bb.420:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_747
# %bb.421:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_747
.LBB4_92:
	xor	edx, edx
.LBB4_750:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_752
# %bb.751:
	vmovsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	vandpd	xmm1, xmm0, xmmword ptr [rip + .LCPI4_2]
	vmovddup	xmm2, qword ptr [rip + .LCPI4_1] # xmm2 = [1.0E+0,1.0E+0]
                                        # xmm2 = mem[0,0]
	vorpd	xmm1, xmm2, xmm1
	vxorpd	xmm2, xmm2, xmm2
	vcmpeqsd	xmm2, xmm0, xmm2
	vandnpd	xmm1, xmm2, xmm1
	vcmpunordsd	xmm2, xmm0, xmm0
	vblendvpd	xmm0, xmm1, xmm0, xmm2
	vmovlpd	qword ptr [r8 + 8*rdx], xmm0
	or	rdx, 1
.LBB4_752:
	add	rsi, rax
	je	.LBB4_938
# %bb.753:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_754:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vmovlpd	qword ptr [r8 + 8*rdx], xmm3
	vmovsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vmovlpd	qword ptr [r8 + 8*rdx + 8], xmm3
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_754
	jmp	.LBB4_938
.LBB4_93:
	cmp	esi, 8
	jle	.LBB4_163
# %bb.94:
	cmp	esi, 9
	je	.LBB4_258
# %bb.95:
	cmp	esi, 11
	je	.LBB4_261
# %bb.96:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.97:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.98:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_423
# %bb.99:
	xor	edx, edx
	jmp	.LBB4_426
.LBB4_100:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_216
# %bb.101:
	cmp	esi, 11
	je	.LBB4_264
# %bb.102:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.103:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.104:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_430
# %bb.105:
	xor	edx, edx
	jmp	.LBB4_433
.LBB4_106:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_219
# %bb.107:
	cmp	esi, 11
	je	.LBB4_267
# %bb.108:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.109:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.110:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_111
# %bb.437:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_755
# %bb.438:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_755
.LBB4_111:
	xor	edx, edx
.LBB4_758:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_853
# %bb.759:
	cmp	byte ptr [rcx + rdx], 0
	jne	.LBB4_849
# %bb.760:
	vpxor	xmm0, xmm0, xmm0
	jmp	.LBB4_850
.LBB4_112:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_222
# %bb.113:
	cmp	esi, 11
	je	.LBB4_270
# %bb.114:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.115:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.116:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_440
# %bb.117:
	xor	edx, edx
	jmp	.LBB4_443
.LBB4_118:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_225
# %bb.119:
	cmp	esi, 11
	je	.LBB4_273
# %bb.120:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.121:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.122:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_447
# %bb.123:
	xor	edx, edx
	jmp	.LBB4_450
.LBB4_124:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_228
# %bb.125:
	cmp	esi, 11
	je	.LBB4_276
# %bb.126:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.127:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.128:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_454
# %bb.129:
	xor	edx, edx
	jmp	.LBB4_457
.LBB4_130:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_231
# %bb.131:
	cmp	esi, 11
	je	.LBB4_279
# %bb.132:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.133:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.134:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_463
# %bb.135:
	xor	edx, edx
	jmp	.LBB4_466
.LBB4_136:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_234
# %bb.137:
	cmp	esi, 11
	je	.LBB4_282
# %bb.138:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.139:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.140:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_141
# %bb.472:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_761
# %bb.473:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_761
.LBB4_141:
	xor	edx, edx
.LBB4_764:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_769
# %bb.765:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
	jmp	.LBB4_767
.LBB4_766:                              #   in Loop: Header=BB4_767 Depth=1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	je	.LBB4_769
.LBB4_767:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_766
# %bb.768:                              #   in Loop: Header=BB4_767 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_766
.LBB4_142:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_237
# %bb.143:
	cmp	esi, 11
	je	.LBB4_285
# %bb.144:
	cmp	esi, 12
	jne	.LBB4_938
# %bb.145:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.146:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_475
# %bb.147:
	xor	edx, edx
	jmp	.LBB4_478
.LBB4_148:
	cmp	esi, 2
	je	.LBB4_288
# %bb.149:
	cmp	esi, 3
	jne	.LBB4_938
# %bb.150:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.151:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_152
# %bb.484:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_780
# %bb.485:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_780
.LBB4_152:
	xor	edx, edx
.LBB4_783:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_785
# %bb.784:
	vmovsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	vandpd	xmm1, xmm0, xmmword ptr [rip + .LCPI4_2]
	vmovddup	xmm2, qword ptr [rip + .LCPI4_1] # xmm2 = [1.0E+0,1.0E+0]
                                        # xmm2 = mem[0,0]
	vorpd	xmm1, xmm2, xmm1
	vxorpd	xmm2, xmm2, xmm2
	vcmpeqsd	xmm2, xmm0, xmm2
	vandnpd	xmm1, xmm2, xmm1
	vcmpunordsd	xmm2, xmm0, xmm0
	vblendvpd	xmm0, xmm1, xmm0, xmm2
	vcvttsd2si	edi, xmm0
	mov	byte ptr [r8 + rdx], dil
	or	rdx, 1
.LBB4_785:
	add	rsi, rax
	je	.LBB4_938
# %bb.786:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_787:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	byte ptr [r8 + rdx], sil
	vmovsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	byte ptr [r8 + rdx + 1], sil
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_787
	jmp	.LBB4_938
.LBB4_153:
	cmp	esi, 2
	je	.LBB4_291
# %bb.154:
	cmp	esi, 3
	jne	.LBB4_938
# %bb.155:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.156:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_157
# %bb.487:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_788
# %bb.488:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_788
.LBB4_157:
	xor	edx, edx
.LBB4_791:
	vxorps	xmm0, xmm0, xmm0
.LBB4_792:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_794
# %bb.793:                              #   in Loop: Header=BB4_792 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_794:                              #   in Loop: Header=BB4_792 Depth=1
	vcvttss2si	esi, xmm1
	mov	byte ptr [r8 + rdx], sil
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_792
	jmp	.LBB4_938
.LBB4_158:
	cmp	esi, 7
	je	.LBB4_294
# %bb.159:
	cmp	esi, 8
	jne	.LBB4_938
# %bb.160:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.161:
	mov	r10d, r9d
	movabs	r11, -9223372036854775808
	cmp	r9d, 4
	jae	.LBB4_490
# %bb.162:
	xor	esi, esi
	jmp	.LBB4_897
.LBB4_163:
	cmp	esi, 7
	je	.LBB4_297
# %bb.164:
	cmp	esi, 8
	jne	.LBB4_938
# %bb.165:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.166:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_493
# %bb.167:
	xor	edx, edx
	jmp	.LBB4_903
.LBB4_168:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.169:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_170
# %bb.330:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_636
# %bb.331:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_636
.LBB4_170:
	xor	edx, edx
.LBB4_639:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_641
.LBB4_640:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_640
.LBB4_641:
	cmp	rsi, 3
	jb	.LBB4_938
.LBB4_642:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	dword ptr [rcx + 4*rdx + 4], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	dword ptr [rcx + 4*rdx + 8], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	dword ptr [rcx + 4*rdx + 12], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_642
	jmp	.LBB4_938
.LBB4_171:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.172:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_333
# %bb.173:
	xor	edx, edx
	jmp	.LBB4_336
.LBB4_174:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.175:
	mov	r10d, r9d
	cmp	r9d, 128
	jb	.LBB4_176
# %bb.337:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_643
# %bb.338:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_643
.LBB4_176:
	xor	r11d, r11d
.LBB4_646:
	mov	rsi, r11
	not	rsi
	test	r10b, 1
	je	.LBB4_648
# %bb.647:
	mov	dil, byte ptr [rcx + r11]
	test	dil, dil
	setne	r9b
	neg	r9b
	test	dil, dil
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + r11], dil
	or	r11, 1
.LBB4_648:
	add	rsi, r10
	je	.LBB4_938
# %bb.649:
	mov	esi, 1
.LBB4_650:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + r11]
	test	al, al
	setne	dl
	neg	dl
	test	al, al
	movzx	eax, dl
	cmovg	eax, esi
	mov	byte ptr [r8 + r11], al
	movzx	eax, byte ptr [rcx + r11 + 1]
	test	al, al
	setne	dl
	neg	dl
	test	al, al
	movzx	eax, dl
	cmovg	eax, esi
	mov	byte ptr [r8 + r11 + 1], al
	add	r11, 2
	cmp	r10, r11
	jne	.LBB4_650
	jmp	.LBB4_938
.LBB4_177:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.178:
	mov	r11d, r9d
	cmp	r9d, 64
	jb	.LBB4_179
# %bb.340:
	lea	rdx, [rcx + r11]
	cmp	rdx, r8
	jbe	.LBB4_651
# %bb.341:
	lea	rdx, [r8 + 2*r11]
	cmp	rdx, rcx
	jbe	.LBB4_651
.LBB4_179:
	xor	edx, edx
.LBB4_654:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_656
# %bb.655:
	mov	r9b, byte ptr [rcx + rdx]
	xor	r10d, r10d
	test	r9b, r9b
	setne	r10b
	neg	r10d
	test	r9b, r9b
	mov	edi, 1
	cmovle	edi, r10d
	mov	word ptr [r8 + 2*rdx], di
	or	rdx, 1
.LBB4_656:
	add	rsi, r11
	je	.LBB4_938
# %bb.657:
	mov	esi, 1
.LBB4_658:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx], di
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx + 2], di
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_658
	jmp	.LBB4_938
.LBB4_180:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.181:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_182
# %bb.343:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_659
# %bb.344:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_659
.LBB4_182:
	xor	edx, edx
.LBB4_662:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_664
.LBB4_663:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_663
.LBB4_664:
	cmp	rsi, 3
	jb	.LBB4_938
.LBB4_665:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	qword ptr [rcx + 8*rdx + 8], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	qword ptr [rcx + 8*rdx + 16], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	qword ptr [rcx + 8*rdx + 24], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_665
	jmp	.LBB4_938
.LBB4_183:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.184:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_346
# %bb.185:
	xor	edx, edx
	jmp	.LBB4_349
.LBB4_186:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.187:
	mov	eax, r9d
	cmp	r9d, 64
	jb	.LBB4_188
# %bb.350:
	lea	rdx, [rcx + 2*rax]
	cmp	rdx, r8
	jbe	.LBB4_666
# %bb.351:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_666
.LBB4_188:
	xor	edx, edx
.LBB4_669:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_671
.LBB4_670:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_670
.LBB4_671:
	cmp	rsi, 3
	jb	.LBB4_938
.LBB4_672:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	word ptr [rcx + 2*rdx + 2], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	word ptr [rcx + 2*rdx + 4], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	word ptr [rcx + 2*rdx + 6], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_672
	jmp	.LBB4_938
.LBB4_189:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.190:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_191
# %bb.353:
	lea	rdx, [rcx + 2*rax]
	cmp	rdx, r8
	jbe	.LBB4_673
# %bb.354:
	lea	rdx, [r8 + 2*rax]
	cmp	rdx, rcx
	jbe	.LBB4_673
.LBB4_191:
	xor	edx, edx
.LBB4_925:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_927
.LBB4_926:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_926
.LBB4_927:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_928:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx + 2], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 2], si
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx + 4], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 4], si
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx + 6], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 6], si
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_928
	jmp	.LBB4_938
.LBB4_192:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.193:
	mov	r10d, r9d
	cmp	r9d, 64
	jb	.LBB4_194
# %bb.356:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB4_676
# %bb.357:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_676
.LBB4_194:
	xor	r11d, r11d
.LBB4_679:
	mov	rsi, r11
	not	rsi
	test	r10b, 1
	je	.LBB4_681
# %bb.680:
	movzx	edi, word ptr [rcx + 2*r11]
	test	di, di
	setne	r9b
	neg	r9b
	test	di, di
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + r11], dil
	or	r11, 1
.LBB4_681:
	add	rsi, r10
	je	.LBB4_938
# %bb.682:
	mov	esi, 1
.LBB4_683:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*r11]
	test	di, di
	setne	al
	neg	al
	test	di, di
	movzx	eax, al
	cmovg	eax, esi
	mov	byte ptr [r8 + r11], al
	movzx	eax, word ptr [rcx + 2*r11 + 2]
	test	ax, ax
	setne	dl
	neg	dl
	test	ax, ax
	movzx	eax, dl
	cmovg	eax, esi
	mov	byte ptr [r8 + r11 + 1], al
	add	r11, 2
	cmp	r10, r11
	jne	.LBB4_683
	jmp	.LBB4_938
.LBB4_195:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.196:
	mov	r11d, r9d
	cmp	r9d, 32
	jb	.LBB4_197
# %bb.359:
	lea	rdx, [rcx + 2*r11]
	cmp	rdx, r8
	jbe	.LBB4_684
# %bb.360:
	lea	rdx, [r8 + 2*r11]
	cmp	rdx, rcx
	jbe	.LBB4_684
.LBB4_197:
	xor	edx, edx
.LBB4_933:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_935
# %bb.934:
	movzx	r9d, word ptr [rcx + 2*rdx]
	xor	r10d, r10d
	test	r9w, r9w
	setne	r10b
	neg	r10d
	test	r9w, r9w
	mov	edi, 1
	cmovle	edi, r10d
	mov	word ptr [r8 + 2*rdx], di
	or	rdx, 1
.LBB4_935:
	add	rsi, r11
	je	.LBB4_938
# %bb.936:
	mov	esi, 1
.LBB4_937:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	movzx	eax, word ptr [rcx + 2*rdx + 2]
	xor	edi, edi
	test	ax, ax
	setne	dil
	neg	edi
	test	ax, ax
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx + 2], di
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_937
	jmp	.LBB4_938
.LBB4_198:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.199:
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB4_200
# %bb.362:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB4_687
# %bb.363:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_687
.LBB4_200:
	xor	r11d, r11d
.LBB4_690:
	mov	rsi, r11
	not	rsi
	test	r10b, 1
	je	.LBB4_692
# %bb.691:
	mov	rdi, qword ptr [rcx + 8*r11]
	test	rdi, rdi
	setne	r9b
	neg	r9b
	test	rdi, rdi
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + r11], dil
	or	r11, 1
.LBB4_692:
	add	rsi, r10
	je	.LBB4_938
# %bb.693:
	mov	esi, 1
.LBB4_694:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*r11]
	test	rdi, rdi
	setne	al
	neg	al
	test	rdi, rdi
	movzx	eax, al
	cmovg	eax, esi
	mov	byte ptr [r8 + r11], al
	mov	rax, qword ptr [rcx + 8*r11 + 8]
	test	rax, rax
	setne	dl
	neg	dl
	test	rax, rax
	movzx	eax, dl
	cmovg	eax, esi
	mov	byte ptr [r8 + r11 + 1], al
	add	r11, 2
	cmp	r10, r11
	jne	.LBB4_694
	jmp	.LBB4_938
.LBB4_201:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.202:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB4_365
# %bb.203:
	xor	edx, edx
	jmp	.LBB4_368
.LBB4_204:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.205:
	mov	eax, r9d
	cmp	r9d, 128
	jb	.LBB4_206
# %bb.370:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_695
# %bb.371:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_695
.LBB4_206:
	xor	edx, edx
.LBB4_698:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_700
.LBB4_699:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_699
.LBB4_700:
	cmp	rsi, 3
	jb	.LBB4_938
.LBB4_701:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_701
	jmp	.LBB4_938
.LBB4_207:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.208:
	mov	eax, r9d
	cmp	r9d, 64
	jb	.LBB4_209
# %bb.373:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_702
# %bb.374:
	lea	rdx, [r8 + 2*rax]
	cmp	rdx, rcx
	jbe	.LBB4_702
.LBB4_209:
	xor	edx, edx
.LBB4_705:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_707
.LBB4_706:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_706
.LBB4_707:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_708:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 2], si
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 4], si
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx + 6], si
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_708
	jmp	.LBB4_938
.LBB4_210:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.211:
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB4_212
# %bb.376:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB4_709
# %bb.377:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_709
.LBB4_212:
	xor	r11d, r11d
.LBB4_712:
	mov	rsi, r11
	not	rsi
	test	r10b, 1
	je	.LBB4_714
# %bb.713:
	mov	edi, dword ptr [rcx + 4*r11]
	test	edi, edi
	setne	r9b
	neg	r9b
	test	edi, edi
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + r11], dil
	or	r11, 1
.LBB4_714:
	add	rsi, r10
	je	.LBB4_938
# %bb.715:
	mov	esi, 1
.LBB4_716:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*r11]
	test	edi, edi
	setne	al
	neg	al
	test	edi, edi
	movzx	eax, al
	cmovg	eax, esi
	mov	byte ptr [r8 + r11], al
	mov	eax, dword ptr [rcx + 4*r11 + 4]
	test	eax, eax
	setne	dl
	neg	dl
	test	eax, eax
	movzx	eax, dl
	cmovg	eax, esi
	mov	byte ptr [r8 + r11 + 1], al
	add	r11, 2
	cmp	r10, r11
	jne	.LBB4_716
	jmp	.LBB4_938
.LBB4_213:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.214:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB4_379
# %bb.215:
	xor	edx, edx
	jmp	.LBB4_382
.LBB4_216:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.217:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_384
# %bb.218:
	xor	edx, edx
	jmp	.LBB4_387
.LBB4_219:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.220:
	mov	r11d, r9d
	cmp	r9d, 16
	jb	.LBB4_221
# %bb.388:
	lea	rdx, [rcx + r11]
	cmp	rdx, r8
	jbe	.LBB4_717
# %bb.389:
	lea	rdx, [r8 + 8*r11]
	cmp	rdx, rcx
	jbe	.LBB4_717
.LBB4_221:
	xor	edx, edx
.LBB4_720:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_722
# %bb.721:
	mov	r9b, byte ptr [rcx + rdx]
	xor	r10d, r10d
	test	r9b, r9b
	setne	r10b
	neg	r10
	test	r9b, r9b
	mov	edi, 1
	cmovle	rdi, r10
	mov	qword ptr [r8 + 8*rdx], rdi
	or	rdx, 1
.LBB4_722:
	add	rsi, r11
	je	.LBB4_938
# %bb.723:
	mov	esi, 1
.LBB4_724:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	rdi
	test	al, al
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx], rdi
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	rdi
	test	al, al
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx + 8], rdi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_724
	jmp	.LBB4_938
.LBB4_222:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.223:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_224
# %bb.391:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_725
# %bb.392:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_725
.LBB4_224:
	xor	edx, edx
.LBB4_728:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_730
.LBB4_729:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_729
.LBB4_730:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_731:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx + 8], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 8], rsi
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx + 16], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 16], rsi
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx + 24], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 24], rsi
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_731
	jmp	.LBB4_938
.LBB4_225:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.226:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_394
# %bb.227:
	xor	edx, edx
	jmp	.LBB4_397
.LBB4_228:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.229:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB4_398
# %bb.230:
	xor	edx, edx
	jmp	.LBB4_401
.LBB4_231:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.232:
	mov	r11d, r9d
	cmp	r9d, 16
	jb	.LBB4_233
# %bb.403:
	lea	rdx, [rcx + 8*r11]
	cmp	rdx, r8
	jbe	.LBB4_732
# %bb.404:
	lea	rdx, [r8 + 8*r11]
	cmp	rdx, rcx
	jbe	.LBB4_732
.LBB4_233:
	xor	edx, edx
.LBB4_735:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_737
# %bb.736:
	mov	r9, qword ptr [rcx + 8*rdx]
	xor	r10d, r10d
	test	r9, r9
	setne	r10b
	neg	r10
	test	r9, r9
	mov	edi, 1
	cmovle	rdi, r10
	mov	qword ptr [r8 + 8*rdx], rdi
	or	rdx, 1
.LBB4_737:
	add	rsi, r11
	je	.LBB4_938
# %bb.738:
	mov	esi, 1
.LBB4_739:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	rax
	test	rdi, rdi
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	mov	rax, qword ptr [rcx + 8*rdx + 8]
	xor	edi, edi
	test	rax, rax
	setne	dil
	neg	rdi
	test	rax, rax
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx + 8], rdi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_739
	jmp	.LBB4_938
.LBB4_234:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.235:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_236
# %bb.406:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_740
# %bb.407:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_740
.LBB4_236:
	xor	edx, edx
.LBB4_743:
	mov	r9, rdx
	not	r9
	add	r9, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_745
.LBB4_744:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_744
.LBB4_745:
	cmp	r9, 3
	jb	.LBB4_938
.LBB4_746:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	byte ptr [rcx + rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 8], rsi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 16], rsi
	xor	esi, esi
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx + 24], rsi
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_746
	jmp	.LBB4_938
.LBB4_237:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.238:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB4_409
# %bb.239:
	xor	edx, edx
	jmp	.LBB4_412
.LBB4_240:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.241:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_496
# %bb.242:
	xor	edx, edx
	jmp	.LBB4_499
.LBB4_243:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.244:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_501
# %bb.245:
	xor	edx, edx
	jmp	.LBB4_504
.LBB4_246:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.247:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_506
# %bb.248:
	xor	edx, edx
	jmp	.LBB4_509
.LBB4_249:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.250:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_513
# %bb.251:
	xor	edx, edx
	jmp	.LBB4_516
.LBB4_252:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.253:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_520
# %bb.254:
	xor	edx, edx
	jmp	.LBB4_911
.LBB4_255:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.256:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_523
# %bb.257:
	xor	edx, edx
	jmp	.LBB4_526
.LBB4_258:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.259:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_528
# %bb.260:
	xor	edx, edx
	jmp	.LBB4_917
.LBB4_261:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.262:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_263
# %bb.531:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_795
# %bb.532:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_795
.LBB4_263:
	xor	edx, edx
.LBB4_798:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_802
# %bb.799:
	vmovss	xmm0, dword ptr [rcx + 4*rdx]   # xmm0 = mem[0],zero,zero,zero
	vucomiss	xmm0, xmm0
	jp	.LBB4_801
# %bb.800:
	vmovmskps	edi, xmm0
	and	edi, 1
	neg	edi
	or	edi, 1
	vcvtsi2ss	xmm1, xmm15, edi
	vxorps	xmm2, xmm2, xmm2
	vcmpeqss	xmm0, xmm0, xmm2
	vandnps	xmm0, xmm0, xmm1
.LBB4_801:
	vmovss	dword ptr [r8 + 4*rdx], xmm0
	or	rdx, 1
.LBB4_802:
	add	rsi, rax
	je	.LBB4_938
# %bb.803:
	vxorps	xmm0, xmm0, xmm0
.LBB4_804:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_806
# %bb.805:                              #   in Loop: Header=BB4_804 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_806:                              #   in Loop: Header=BB4_804 Depth=1
	vmovss	dword ptr [r8 + 4*rdx], xmm1
	vmovss	xmm1, dword ptr [rcx + 4*rdx + 4] # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_808
# %bb.807:                              #   in Loop: Header=BB4_804 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_808:                              #   in Loop: Header=BB4_804 Depth=1
	vmovss	dword ptr [r8 + 4*rdx + 4], xmm1
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_804
	jmp	.LBB4_938
.LBB4_264:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.265:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_534
# %bb.266:
	xor	edx, edx
	jmp	.LBB4_537
.LBB4_267:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.268:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_269
# %bb.541:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_809
# %bb.542:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_809
.LBB4_269:
	xor	edx, edx
.LBB4_812:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_868
# %bb.813:
	cmp	byte ptr [rcx + rdx], 0
	jne	.LBB4_864
# %bb.814:
	vpxor	xmm0, xmm0, xmm0
	jmp	.LBB4_865
.LBB4_270:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.271:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_544
# %bb.272:
	xor	edx, edx
	jmp	.LBB4_547
.LBB4_273:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.274:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_551
# %bb.275:
	xor	edx, edx
	jmp	.LBB4_554
.LBB4_276:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.277:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_558
# %bb.278:
	xor	edx, edx
	jmp	.LBB4_561
.LBB4_279:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.280:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_567
# %bb.281:
	xor	edx, edx
	jmp	.LBB4_570
.LBB4_282:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.283:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_284
# %bb.576:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_815
# %bb.577:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_815
.LBB4_284:
	xor	edx, edx
.LBB4_818:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_823
# %bb.819:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_821
.LBB4_820:                              #   in Loop: Header=BB4_821 Depth=1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	je	.LBB4_823
.LBB4_821:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_820
# %bb.822:                              #   in Loop: Header=BB4_821 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_820
.LBB4_285:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.286:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_579
# %bb.287:
	xor	edx, edx
	jmp	.LBB4_582
.LBB4_288:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.289:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_290
# %bb.588:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_834
# %bb.589:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_834
.LBB4_290:
	xor	edx, edx
.LBB4_837:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_839
# %bb.838:
	vmovsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	vandpd	xmm1, xmm0, xmmword ptr [rip + .LCPI4_2]
	vmovddup	xmm2, qword ptr [rip + .LCPI4_1] # xmm2 = [1.0E+0,1.0E+0]
                                        # xmm2 = mem[0,0]
	vorpd	xmm1, xmm2, xmm1
	vxorpd	xmm2, xmm2, xmm2
	vcmpeqsd	xmm2, xmm0, xmm2
	vandnpd	xmm1, xmm2, xmm1
	vcmpunordsd	xmm2, xmm0, xmm0
	vblendvpd	xmm0, xmm1, xmm0, xmm2
	vcvttsd2si	edi, xmm0
	mov	byte ptr [r8 + rdx], dil
	or	rdx, 1
.LBB4_839:
	add	rsi, rax
	je	.LBB4_938
# %bb.840:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_841:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	byte ptr [r8 + rdx], sil
	vmovsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	byte ptr [r8 + rdx + 1], sil
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_841
	jmp	.LBB4_938
.LBB4_291:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.292:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_293
# %bb.591:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_842
# %bb.592:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_842
.LBB4_293:
	xor	edx, edx
.LBB4_845:
	vxorps	xmm0, xmm0, xmm0
.LBB4_846:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_848
# %bb.847:                              #   in Loop: Header=BB4_846 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_848:                              #   in Loop: Header=BB4_846 Depth=1
	vcvttss2si	esi, xmm1
	mov	byte ptr [r8 + rdx], sil
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_846
	jmp	.LBB4_938
.LBB4_294:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.295:
	mov	eax, r9d
	cmp	r9d, 16
	jae	.LBB4_594
# %bb.296:
	xor	edx, edx
	jmp	.LBB4_597
.LBB4_297:
	test	r9d, r9d
	jle	.LBB4_938
# %bb.298:
	mov	eax, r9d
	cmp	r9d, 32
	jae	.LBB4_599
# %bb.299:
	xor	edx, edx
	jmp	.LBB4_602
.LBB4_306:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastd	xmm2, dword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_307:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpand	xmm3, xmm3, xmm2
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpand	xmm4, xmm4, xmm2
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpand	xmm5, xmm5, xmm2
	vpcmpeqq	ymm6, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpand	xmm6, xmm6, xmm2
	vmovdqu	xmmword ptr [r8 + 4*rsi], xmm3
	vmovdqu	xmmword ptr [r8 + 4*rsi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + 4*rsi + 32], xmm5
	vmovdqu	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_307
# %bb.308:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_309:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_309
	jmp	.LBB4_938
.LBB4_310:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_311:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqw	xmm3, xmm0, xmmword ptr [rcx + 2*rsi]
	vpxor	xmm3, xmm3, xmm1
	vpmovzxwd	ymm3, xmm3              # ymm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	vpcmpeqw	xmm4, xmm0, xmmword ptr [rcx + 2*rsi + 16]
	vpand	ymm3, ymm3, ymm2
	vpxor	xmm4, xmm4, xmm1
	vpmovzxwd	ymm4, xmm4              # ymm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqw	xmm5, xmm0, xmmword ptr [rcx + 2*rsi + 32]
	vpxor	xmm5, xmm5, xmm1
	vpmovzxwd	ymm5, xmm5              # ymm5 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqw	xmm6, xmm0, xmmword ptr [rcx + 2*rsi + 48]
	vpxor	xmm6, xmm6, xmm1
	vpmovzxwd	ymm6, xmm6              # ymm6 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 4*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_311
# %bb.312:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_313:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_313
	jmp	.LBB4_938
.LBB4_314:
	mov	edx, r10d
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_315:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm3, xmmword ptr [rcx + 2*rsi]
	vmovdqu	xmm4, xmmword ptr [rcx + 2*rsi + 16]
	vmovdqu	xmm5, xmmword ptr [rcx + 2*rsi + 32]
	vmovdqu	xmm6, xmmword ptr [rcx + 2*rsi + 48]
	vpcmpgtw	xmm7, xmm3, xmm0
	vpmovsxwd	ymm9, xmm7
	vpcmpgtw	xmm1, xmm4, xmm0
	vpmovsxwd	ymm10, xmm1
	vpcmpgtw	xmm7, xmm5, xmm0
	vpmovsxwd	ymm7, xmm7
	vpcmpgtw	xmm1, xmm6, xmm0
	vpmovsxwd	ymm1, xmm1
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxwd	ymm3, xmm3
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxwd	ymm4, xmm4
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxwd	ymm5, xmm5
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxwd	ymm6, xmm6
	vblendvps	ymm3, ymm3, ymm2, ymm9
	vblendvps	ymm4, ymm4, ymm2, ymm10
	vblendvps	ymm5, ymm5, ymm2, ymm7
	vblendvps	ymm1, ymm6, ymm2, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm1
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_315
# %bb.316:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_317:
	mov	esi, 1
.LBB4_318:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_318
	jmp	.LBB4_938
.LBB4_319:
	mov	edx, r10d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm8, ymm8, ymm8
	vbroadcastss	xmm2, dword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_320:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm7, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpgtq	ymm3, ymm4, ymm0
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm9, xmm3, xmm1
	vpcmpgtq	ymm1, ymm5, ymm0
	vextracti128	xmm3, ymm1, 1
	vpackssdw	xmm10, xmm1, xmm3
	vpcmpgtq	ymm3, ymm6, ymm0
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm11, xmm3, xmm1
	vpcmpgtq	ymm3, ymm7, ymm0
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm1, xmm3, xmm1
	vpcmpeqq	ymm3, ymm4, ymm0
	vpxor	ymm3, ymm8, ymm3
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpcmpeqq	ymm4, ymm5, ymm0
	vpxor	ymm4, ymm8, ymm4
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpcmpeqq	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm8, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpcmpeqq	ymm6, ymm7, ymm0
	vpxor	ymm6, ymm8, ymm6
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vblendvps	xmm3, xmm3, xmm2, xmm9
	vblendvps	xmm4, xmm4, xmm2, xmm10
	vblendvps	xmm5, xmm5, xmm2, xmm11
	vblendvps	xmm1, xmm6, xmm2, xmm1
	vmovups	xmmword ptr [r8 + 4*rsi], xmm3
	vmovups	xmmword ptr [r8 + 4*rsi + 16], xmm4
	vmovups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	vmovups	xmmword ptr [r8 + 4*rsi + 48], xmm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_320
# %bb.321:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_322:
	mov	esi, 1
.LBB4_323:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	eax
	test	rdi, rdi
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_323
	jmp	.LBB4_938
.LBB4_333:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
.LBB4_334:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	ymm2, ymm0, ymmword ptr [rcx + 4*rsi]
	vpxor	ymm2, ymm2, ymm1
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vpsrlw	xmm2, xmm2, 15
	vpcmpeqd	ymm3, ymm0, ymmword ptr [rcx + 4*rsi + 32]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpsrlw	xmm3, xmm3, 15
	vpcmpeqd	ymm4, ymm0, ymmword ptr [rcx + 4*rsi + 64]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpsrlw	xmm4, xmm4, 15
	vpcmpeqd	ymm5, ymm0, ymmword ptr [rcx + 4*rsi + 96]
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpsrlw	xmm5, xmm5, 15
	vmovdqu	xmmword ptr [r8 + 2*rsi], xmm2
	vmovdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
	vmovdqu	xmmword ptr [r8 + 2*rsi + 32], xmm4
	vmovdqu	xmmword ptr [r8 + 2*rsi + 48], xmm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_334
# %bb.335:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_336:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_336
	jmp	.LBB4_938
.LBB4_346:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	xmm2, xmmword ptr [rip + .LCPI4_13] # xmm2 = <1,1,1,1,u,u,u,u>
.LBB4_347:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpackssdw	xmm3, xmm3, xmm3
	vpand	xmm3, xmm3, xmm2
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpackssdw	xmm4, xmm4, xmm4
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpand	xmm4, xmm4, xmm2
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpackssdw	xmm5, xmm5, xmm5
	vpand	xmm5, xmm5, xmm2
	vpcmpeqq	ymm6, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpackssdw	xmm6, xmm6, xmm6
	vpand	xmm6, xmm6, xmm2
	vinserti128	ymm5, ymm5, xmm6, 1
	vinserti128	ymm3, ymm3, xmm4, 1
	vpunpcklqdq	ymm3, ymm3, ymm5        # ymm3 = ymm3[0],ymm5[0],ymm3[2],ymm5[2]
	vpermq	ymm3, ymm3, 216                 # ymm3 = ymm3[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_347
# %bb.348:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_349:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_349
	jmp	.LBB4_938
.LBB4_365:
	mov	edx, r10d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm9, ymm9, ymm9
	vmovdqa	xmm10, xmmword ptr [rip + .LCPI4_13] # xmm10 = <1,1,1,1,u,u,u,u>
.LBB4_366:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm7, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm8, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpgtq	ymm3, ymm7, ymm0
	vextracti128	xmm5, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm5
	vpackssdw	xmm11, xmm3, xmm3
	vpcmpgtq	ymm5, ymm8, ymm0
	vextracti128	xmm1, ymm5, 1
	vpackssdw	xmm1, xmm5, xmm1
	vpackssdw	xmm12, xmm1, xmm1
	vpcmpgtq	ymm1, ymm6, ymm0
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vpackssdw	xmm1, xmm1, xmm1
	vpcmpgtq	ymm2, ymm4, ymm0
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vpackssdw	xmm2, xmm2, xmm2
	vpcmpeqq	ymm3, ymm7, ymm0
	vpxor	ymm3, ymm9, ymm3
	vextracti128	xmm7, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm7
	vpackssdw	xmm3, xmm3, xmm3
	vpcmpeqq	ymm7, ymm8, ymm0
	vpxor	ymm7, ymm9, ymm7
	vextracti128	xmm5, ymm7, 1
	vpackssdw	xmm5, xmm7, xmm5
	vpackssdw	xmm5, xmm5, xmm5
	vpcmpeqq	ymm6, ymm6, ymm0
	vpxor	ymm6, ymm9, ymm6
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpackssdw	xmm6, xmm6, xmm6
	vpcmpeqq	ymm4, ymm4, ymm0
	vpxor	ymm4, ymm9, ymm4
	vextracti128	xmm7, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm7
	vpackssdw	xmm4, xmm4, xmm4
	vpblendvb	xmm3, xmm3, xmm10, xmm11
	vpblendvb	xmm5, xmm5, xmm10, xmm12
	vpblendvb	xmm1, xmm6, xmm10, xmm1
	vpblendvb	xmm2, xmm4, xmm10, xmm2
	vinserti128	ymm1, ymm1, xmm2, 1
	vinserti128	ymm2, ymm3, xmm5, 1
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_366
# %bb.367:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_368:
	mov	esi, 1
.LBB4_369:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	eax
	test	rdi, rdi
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_369
	jmp	.LBB4_938
.LBB4_379:
	mov	edx, r10d
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm8, ymm8, ymm8
	vmovdqa	xmm9, xmmword ptr [rip + .LCPI4_15] # xmm9 = [1,1,1,1,1,1,1,1]
.LBB4_380:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rcx + 4*rsi]
	vmovdqu	ymm5, ymmword ptr [rcx + 4*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 4*rsi + 64]
	vmovdqu	ymm7, ymmword ptr [rcx + 4*rsi + 96]
	vpcmpgtd	ymm3, ymm4, ymm0
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm10, xmm3, xmm1
	vpcmpgtd	ymm1, ymm5, ymm0
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm11, xmm1, xmm2
	vpcmpgtd	ymm2, ymm6, ymm0
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vpcmpgtd	ymm3, ymm7, ymm0
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm1, xmm3, xmm1
	vpcmpeqd	ymm3, ymm4, ymm0
	vpxor	ymm3, ymm8, ymm3
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpcmpeqd	ymm4, ymm5, ymm0
	vpxor	ymm4, ymm8, ymm4
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpcmpeqd	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm8, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpcmpeqd	ymm6, ymm7, ymm0
	vpxor	ymm6, ymm8, ymm6
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpblendvb	xmm3, xmm3, xmm9, xmm10
	vpblendvb	xmm4, xmm4, xmm9, xmm11
	vpblendvb	xmm2, xmm5, xmm9, xmm2
	vpblendvb	xmm1, xmm6, xmm9, xmm1
	vmovdqu	xmmword ptr [r8 + 2*rsi], xmm3
	vmovdqu	xmmword ptr [r8 + 2*rsi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + 2*rsi + 32], xmm2
	vmovdqu	xmmword ptr [r8 + 2*rsi + 48], xmm1
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_380
# %bb.381:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_382:
	mov	esi, 1
.LBB4_383:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	eax
	test	edi, edi
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_383
	jmp	.LBB4_938
.LBB4_384:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_385:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	xmm3, xmm0, xmmword ptr [rcx + 4*rsi]
	vpxor	xmm3, xmm3, xmm1
	vpmovzxdq	ymm3, xmm3              # ymm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	vpcmpeqd	xmm4, xmm0, xmmword ptr [rcx + 4*rsi + 16]
	vpand	ymm3, ymm3, ymm2
	vpxor	xmm4, xmm4, xmm1
	vpmovzxdq	ymm4, xmm4              # ymm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqd	xmm5, xmm0, xmmword ptr [rcx + 4*rsi + 32]
	vpxor	xmm5, xmm5, xmm1
	vpmovzxdq	ymm5, xmm5              # ymm5 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqd	xmm6, xmm0, xmmword ptr [rcx + 4*rsi + 48]
	vpxor	xmm6, xmm6, xmm1
	vpmovzxdq	ymm6, xmm6              # ymm6 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 8*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_385
# %bb.386:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_387:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_387
	jmp	.LBB4_938
.LBB4_394:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_395:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxwq	ymm3, xmm3              # ymm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	vpand	ymm3, ymm3, ymm2
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxwq	ymm4, xmm4              # ymm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxwq	ymm5, xmm5              # ymm5 = xmm5[0],zero,zero,zero,xmm5[1],zero,zero,zero,xmm5[2],zero,zero,zero,xmm5[3],zero,zero,zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxwq	ymm6, xmm6              # ymm6 = xmm6[0],zero,zero,zero,xmm6[1],zero,zero,zero,xmm6[2],zero,zero,zero,xmm6[3],zero,zero,zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 8*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_395
# %bb.396:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_397:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_397
	jmp	.LBB4_938
.LBB4_398:
	mov	edx, r10d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_399:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	vpcmpgtw	xmm7, xmm3, xmm0
	vpmovsxwq	ymm9, xmm7
	vpcmpgtw	xmm1, xmm4, xmm0
	vpmovsxwq	ymm10, xmm1
	vpcmpgtw	xmm7, xmm5, xmm0
	vpmovsxwq	ymm7, xmm7
	vpcmpgtw	xmm1, xmm6, xmm0
	vpmovsxwq	ymm1, xmm1
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxwq	ymm3, xmm3
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxwq	ymm4, xmm4
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxwq	ymm5, xmm5
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxwq	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_399
# %bb.400:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_401:
	mov	esi, 1
.LBB4_402:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	rax
	test	di, di
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_402
	jmp	.LBB4_938
.LBB4_409:
	mov	edx, r10d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_410:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm3, xmmword ptr [rcx + 4*rsi]
	vmovdqu	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	vmovdqu	xmm5, xmmword ptr [rcx + 4*rsi + 32]
	vmovdqu	xmm6, xmmword ptr [rcx + 4*rsi + 48]
	vpcmpgtd	xmm7, xmm3, xmm0
	vpmovsxdq	ymm9, xmm7
	vpcmpgtd	xmm1, xmm4, xmm0
	vpmovsxdq	ymm10, xmm1
	vpcmpgtd	xmm7, xmm5, xmm0
	vpmovsxdq	ymm7, xmm7
	vpcmpgtd	xmm1, xmm6, xmm0
	vpmovsxdq	ymm1, xmm1
	vpcmpeqd	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxdq	ymm3, xmm3
	vpcmpeqd	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxdq	ymm4, xmm4
	vpcmpeqd	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxdq	ymm5, xmm5
	vpcmpeqd	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxdq	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_410
# %bb.411:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_412:
	mov	esi, 1
.LBB4_413:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	rax
	test	edi, edi
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_413
	jmp	.LBB4_938
.LBB4_769:
	cmp	rsi, 3
	jb	.LBB4_938
# %bb.770:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
	jmp	.LBB4_772
.LBB4_771:                              #   in Loop: Header=BB4_772 Depth=1
	vmovq	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_772:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_773
# %bb.776:                              #   in Loop: Header=BB4_772 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovdqa	xmm1, xmm0
	je	.LBB4_777
.LBB4_774:                              #   in Loop: Header=BB4_772 Depth=1
	vmovq	qword ptr [r8 + 8*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_775
.LBB4_778:                              #   in Loop: Header=BB4_772 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovq	qword ptr [r8 + 8*rdx + 16], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_771
	jmp	.LBB4_779
.LBB4_773:                              #   in Loop: Header=BB4_772 Depth=1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_774
.LBB4_777:                              #   in Loop: Header=BB4_772 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovq	qword ptr [r8 + 8*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	vmovdqa	xmm1, xmm0
	je	.LBB4_778
.LBB4_775:                              #   in Loop: Header=BB4_772 Depth=1
	vmovq	qword ptr [r8 + 8*rdx + 16], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_771
.LBB4_779:                              #   in Loop: Header=BB4_772 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_771
.LBB4_823:
	cmp	rsi, 3
	jb	.LBB4_938
# %bb.824:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_826
.LBB4_825:                              #   in Loop: Header=BB4_826 Depth=1
	vmovd	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_826:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_827
# %bb.830:                              #   in Loop: Header=BB4_826 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovdqa	xmm1, xmm0
	je	.LBB4_831
.LBB4_828:                              #   in Loop: Header=BB4_826 Depth=1
	vmovd	dword ptr [r8 + 4*rdx + 4], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_829
.LBB4_832:                              #   in Loop: Header=BB4_826 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovd	dword ptr [r8 + 4*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_825
	jmp	.LBB4_833
.LBB4_827:                              #   in Loop: Header=BB4_826 Depth=1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_828
.LBB4_831:                              #   in Loop: Header=BB4_826 Depth=1
	vpxor	xmm1, xmm1, xmm1
	vmovd	dword ptr [r8 + 4*rdx + 4], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	vmovdqa	xmm1, xmm0
	je	.LBB4_832
.LBB4_829:                              #   in Loop: Header=BB4_826 Depth=1
	vmovd	dword ptr [r8 + 4*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_825
.LBB4_833:                              #   in Loop: Header=BB4_826 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_825
.LBB4_606:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_607:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	ymm2, ymm0, ymmword ptr [rcx + 4*rsi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqd	ymm3, ymm0, ymmword ptr [rcx + 4*rsi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqd	ymm4, ymm0, ymmword ptr [rcx + 4*rsi + 64]
	vpcmpeqd	ymm5, ymm0, ymmword ptr [rcx + 4*rsi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [r8 + 4*rsi], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 4*rsi + 96], ymm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_607
# %bb.608:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_609
.LBB4_414:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_879
# %bb.415:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI4_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_1] # ymm1 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	vxorpd	xmm2, xmm2, xmm2
	vbroadcastsd	ymm3, qword ptr [rip + .LCPI4_4] # ymm3 = [2.147483648E+9,2.147483648E+9,2.147483648E+9,2.147483648E+9]
	vbroadcastss	xmm4, dword ptr [rip + .LCPI4_5] # xmm4 = [2147483648,2147483648,2147483648,2147483648]
.LBB4_416:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi]
	vcmpunordpd	ymm6, ymm5, ymm2
	vandpd	ymm7, ymm5, ymm0
	vorpd	ymm7, ymm1, ymm7
	vcmpneqpd	ymm8, ymm5, ymm2
	vandpd	ymm7, ymm8, ymm7
	vblendvpd	ymm5, ymm7, ymm5, ymm6
	vcmpltpd	ymm6, ymm5, ymm3
	vextractf128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vsubpd	ymm7, ymm5, ymm3
	vcvttpd2dq	xmm7, ymm7
	vcvttpd2dq	xmm5, ymm5
	vxorpd	xmm7, xmm7, xmm4
	vblendvps	xmm5, xmm7, xmm5, xmm6
	vmovups	xmmword ptr [r8 + 4*rsi], xmm5
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 32]
	vcmpunordpd	ymm6, ymm5, ymm2
	vandpd	ymm7, ymm5, ymm0
	vorpd	ymm7, ymm1, ymm7
	vcmpneqpd	ymm8, ymm5, ymm2
	vandpd	ymm7, ymm8, ymm7
	vblendvpd	ymm5, ymm7, ymm5, ymm6
	vcmpltpd	ymm6, ymm5, ymm3
	vextractf128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vsubpd	ymm7, ymm5, ymm3
	vcvttpd2dq	xmm7, ymm7
	vxorpd	xmm7, xmm7, xmm4
	vcvttpd2dq	xmm5, ymm5
	vblendvps	xmm5, xmm7, xmm5, xmm6
	vmovups	xmmword ptr [r8 + 4*rsi + 16], xmm5
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_416
	jmp	.LBB4_880
.LBB4_613:
	mov	edx, r11d
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_614:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + rsi]     # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + rsi + 24] # xmm6 = mem[0],zero
	vpcmpgtb	xmm7, xmm3, xmm0
	vpmovsxbd	ymm9, xmm7
	vpcmpgtb	xmm1, xmm4, xmm0
	vpmovsxbd	ymm10, xmm1
	vpcmpgtb	xmm7, xmm5, xmm0
	vpmovsxbd	ymm7, xmm7
	vpcmpgtb	xmm1, xmm6, xmm0
	vpmovsxbd	ymm1, xmm1
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxbd	ymm3, xmm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxbd	ymm4, xmm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxbd	ymm5, xmm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxbd	ymm6, xmm6
	vblendvps	ymm3, ymm3, ymm2, ymm9
	vblendvps	ymm4, ymm4, ymm2, ymm10
	vblendvps	ymm5, ymm5, ymm2, ymm7
	vblendvps	ymm1, ymm6, ymm2, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm1
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_614
# %bb.615:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_616
.LBB4_417:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_885
# %bb.418:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	vpbroadcastd	ymm0, dword ptr [rip + .LCPI4_6] # ymm0 = [1,1,1,1,1,1,1,1]
	vxorps	xmm1, xmm1, xmm1
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_8] # ymm2 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	vbroadcastss	ymm3, dword ptr [rip + .LCPI4_5] # ymm3 = [2147483648,2147483648,2147483648,2147483648,2147483648,2147483648,2147483648,2147483648]
.LBB4_419:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi]
	vcmpordps	ymm5, ymm4, ymm1
	vpsrad	ymm6, ymm4, 31
	vpor	ymm6, ymm6, ymm0
	vcvtdq2ps	ymm6, ymm6
	vcmpneqps	ymm7, ymm4, ymm1
	vandps	ymm6, ymm7, ymm6
	vblendvps	ymm4, ymm4, ymm6, ymm5
	vcmpltps	ymm5, ymm4, ymm2
	vsubps	ymm6, ymm4, ymm2
	vcvttps2dq	ymm6, ymm6
	vxorps	ymm6, ymm6, ymm3
	vcvttps2dq	ymm4, ymm4
	vblendvps	ymm4, ymm6, ymm4, ymm5
	vmovups	ymmword ptr [r8 + 4*rsi], ymm4
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 32]
	vcmpordps	ymm5, ymm4, ymm1
	vpsrad	ymm6, ymm4, 31
	vpor	ymm6, ymm6, ymm0
	vcvtdq2ps	ymm6, ymm6
	vcmpneqps	ymm7, ymm4, ymm1
	vandps	ymm6, ymm7, ymm6
	vblendvps	ymm4, ymm4, ymm6, ymm5
	vcmpltps	ymm5, ymm4, ymm2
	vsubps	ymm6, ymm4, ymm2
	vcvttps2dq	ymm6, ymm6
	vxorps	ymm6, ymm6, ymm3
	vcvttps2dq	ymm4, ymm4
	vblendvps	ymm4, ymm6, ymm4, ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_419
	jmp	.LBB4_886
.LBB4_621:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_622:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + rsi]     # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + rsi + 24] # xmm6 = mem[0],zero
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxbd	ymm3, xmm3              # ymm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero,xmm3[4],zero,zero,zero,xmm3[5],zero,zero,zero,xmm3[6],zero,zero,zero,xmm3[7],zero,zero,zero
	vpand	ymm3, ymm3, ymm2
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxbd	ymm4, xmm4              # ymm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero,xmm4[4],zero,zero,zero,xmm4[5],zero,zero,zero,xmm4[6],zero,zero,zero,xmm4[7],zero,zero,zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxbd	ymm5, xmm5              # ymm5 = xmm5[0],zero,zero,zero,xmm5[1],zero,zero,zero,xmm5[2],zero,zero,zero,xmm5[3],zero,zero,zero,xmm5[4],zero,zero,zero,xmm5[5],zero,zero,zero,xmm5[6],zero,zero,zero,xmm5[7],zero,zero,zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxbd	ymm6, xmm6              # ymm6 = xmm6[0],zero,zero,zero,xmm6[1],zero,zero,zero,xmm6[2],zero,zero,zero,xmm6[3],zero,zero,zero,xmm6[4],zero,zero,zero,xmm6[5],zero,zero,zero,xmm6[6],zero,zero,zero,xmm6[7],zero,zero,zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 4*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_622
# %bb.623:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_624
.LBB4_628:
	mov	edx, r11d
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_629:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + 4*rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + 4*rsi + 32]
	vmovdqu	ymm5, ymmword ptr [rcx + 4*rsi + 64]
	vmovdqu	ymm6, ymmword ptr [rcx + 4*rsi + 96]
	vpcmpeqd	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqd	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqd	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqd	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtd	ymm3, ymm2, ymm3
	vpcmpgtd	ymm4, ymm2, ymm4
	vpcmpgtd	ymm5, ymm2, ymm5
	vpcmpgtd	ymm6, ymm2, ymm6
	vblendvps	ymm3, ymm2, ymm7, ymm3
	vblendvps	ymm4, ymm2, ymm8, ymm4
	vblendvps	ymm5, ymm2, ymm9, ymm5
	vblendvps	ymm6, ymm2, ymm10, ymm6
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_629
# %bb.630:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_631
.LBB4_423:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorps	xmm12, xmm12, xmm12
	vpbroadcastd	xmm13, dword ptr [rip + .LCPI4_6] # xmm13 = [1,1,1,1]
.LBB4_424:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm2, xmmword ptr [rcx + 4*rsi]
	vmovups	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	vmovups	xmm4, xmmword ptr [rcx + 4*rsi + 32]
	vmovups	xmm5, xmmword ptr [rcx + 4*rsi + 48]
	vcmpordps	xmm10, xmm12, xmm2
	vcmpordps	xmm11, xmm12, xmm3
	vcmpordps	xmm8, xmm12, xmm4
	vcmpordps	xmm9, xmm12, xmm5
	vpsrad	xmm6, xmm2, 31
	vpor	xmm6, xmm13, xmm6
	vpsrad	xmm7, xmm3, 31
	vpor	xmm7, xmm13, xmm7
	vpsrad	xmm0, xmm4, 31
	vpor	xmm0, xmm13, xmm0
	vpsrad	xmm1, xmm5, 31
	vpor	xmm1, xmm13, xmm1
	vcvtdq2ps	xmm6, xmm6
	vcvtdq2ps	xmm7, xmm7
	vcvtdq2ps	xmm0, xmm0
	vcvtdq2ps	xmm14, xmm1
	vcmpneqps	xmm1, xmm12, xmm2
	vandps	xmm1, xmm1, xmm6
	vcmpneqps	xmm6, xmm12, xmm3
	vandps	xmm6, xmm6, xmm7
	vcmpneqps	xmm7, xmm12, xmm4
	vandps	xmm0, xmm7, xmm0
	vcmpneqps	xmm7, xmm12, xmm5
	vandps	xmm7, xmm14, xmm7
	vblendvps	xmm1, xmm2, xmm1, xmm10
	vblendvps	xmm2, xmm3, xmm6, xmm11
	vblendvps	xmm0, xmm4, xmm0, xmm8
	vblendvps	xmm3, xmm5, xmm7, xmm9
	vcvtps2pd	ymm1, xmm1
	vcvtps2pd	ymm2, xmm2
	vcvtps2pd	ymm0, xmm0
	vcvtps2pd	ymm3, xmm3
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm1
	vmovups	ymmword ptr [r8 + 8*rsi + 32], ymm2
	vmovups	ymmword ptr [r8 + 8*rsi + 64], ymm0
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_424
# %bb.425:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_426:
	vxorps	xmm0, xmm0, xmm0
.LBB4_427:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_429
# %bb.428:                              #   in Loop: Header=BB4_427 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_429:                              #   in Loop: Header=BB4_427 Depth=1
	vcvtss2sd	xmm1, xmm1, xmm1
	vmovsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_427
	jmp	.LBB4_938
.LBB4_430:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastd	xmm1, dword ptr [rip + .LCPI4_6] # xmm1 = [1,1,1,1]
.LBB4_431:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	xmm2, xmm0, xmmword ptr [rcx + 4*rsi]
	vpandn	xmm2, xmm2, xmm1
	vcvtdq2pd	ymm2, xmm2
	vpcmpeqd	xmm3, xmm0, xmmword ptr [rcx + 4*rsi + 16]
	vpandn	xmm3, xmm3, xmm1
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqd	xmm4, xmm0, xmmword ptr [rcx + 4*rsi + 32]
	vpandn	xmm4, xmm4, xmm1
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqd	xmm5, xmm0, xmmword ptr [rcx + 4*rsi + 48]
	vpandn	xmm5, xmm5, xmm1
	vcvtdq2pd	ymm5, xmm5
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm2
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm5
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_431
# %bb.432:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_433:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
	jmp	.LBB4_435
.LBB4_434:                              #   in Loop: Header=BB4_435 Depth=1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_435:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_434
# %bb.436:                              #   in Loop: Header=BB4_435 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_434
.LBB4_440:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastd	xmm2, dword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_441:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpand	xmm3, xmm3, xmm2
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpand	xmm4, xmm4, xmm2
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpand	xmm5, xmm5, xmm2
	vcvtdq2pd	ymm5, xmm5
	vpcmpeqq	ymm6, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpand	xmm6, xmm6, xmm2
	vcvtdq2pd	ymm6, xmm6
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_441
# %bb.442:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_443:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
	jmp	.LBB4_445
.LBB4_444:                              #   in Loop: Header=BB4_445 Depth=1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_445:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_444
# %bb.446:                              #   in Loop: Header=BB4_445 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_444
.LBB4_447:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	xmm2, dword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_448:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxwd	xmm3, xmm3              # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	vpand	xmm3, xmm3, xmm2
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxwd	xmm4, xmm4              # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	vpand	xmm4, xmm4, xmm2
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxwd	xmm5, xmm5              # xmm5 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero
	vpand	xmm5, xmm5, xmm2
	vcvtdq2pd	ymm5, xmm5
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxwd	xmm6, xmm6              # xmm6 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero
	vpand	xmm6, xmm6, xmm2
	vcvtdq2pd	ymm6, xmm6
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_448
# %bb.449:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_450:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
	jmp	.LBB4_452
.LBB4_451:                              #   in Loop: Header=BB4_452 Depth=1
	vmovq	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_452:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_451
# %bb.453:                              #   in Loop: Header=BB4_452 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_451
.LBB4_454:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_455:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	vpcmpgtw	xmm7, xmm3, xmm0
	vpmovsxwq	ymm9, xmm7
	vpcmpgtw	xmm1, xmm4, xmm0
	vpmovsxwq	ymm10, xmm1
	vpcmpgtw	xmm7, xmm5, xmm0
	vpmovsxwq	ymm7, xmm7
	vpcmpgtw	xmm1, xmm6, xmm0
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxwd	xmm3, xmm3
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxwd	xmm4, xmm4
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxwd	xmm5, xmm5
	vcvtdq2pd	ymm5, xmm5
	vpmovsxwq	ymm1, xmm1
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxwd	xmm6, xmm6
	vcvtdq2pd	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_455
# %bb.456:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_457:
	vmovsd	xmm0, qword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero
	vmovsd	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = mem[0],zero
	jmp	.LBB4_459
.LBB4_458:                              #   in Loop: Header=BB4_459 Depth=1
	vmovsd	qword ptr [r8 + 8*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_459:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	vmovapd	xmm2, xmm0
	jne	.LBB4_461
# %bb.460:                              #   in Loop: Header=BB4_459 Depth=1
	vxorpd	xmm2, xmm2, xmm2
.LBB4_461:                              #   in Loop: Header=BB4_459 Depth=1
	vmovapd	xmm3, xmm1
	jg	.LBB4_458
# %bb.462:                              #   in Loop: Header=BB4_459 Depth=1
	vmovapd	xmm3, xmm2
	jmp	.LBB4_458
.LBB4_463:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm11, ymm11, ymm11
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_464:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpgtq	ymm7, ymm3, ymm0
	vpcmpgtq	ymm8, ymm4, ymm0
	vpcmpgtq	ymm9, ymm5, ymm0
	vpcmpgtq	ymm10, ymm6, ymm0
	vpcmpeqq	ymm3, ymm3, ymm0
	vpxor	ymm3, ymm11, ymm3
	vextracti128	xmm1, ymm3, 1
	vpackssdw	xmm1, xmm3, xmm1
	vcvtdq2pd	ymm1, xmm1
	vpcmpeqq	ymm3, ymm4, ymm0
	vpxor	ymm3, ymm11, ymm3
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqq	ymm4, ymm5, ymm0
	vpxor	ymm4, ymm11, ymm4
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqq	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm11, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vcvtdq2pd	ymm5, xmm5
	vblendvpd	ymm1, ymm1, ymm2, ymm7
	vblendvpd	ymm3, ymm3, ymm2, ymm8
	vblendvpd	ymm4, ymm4, ymm2, ymm9
	vblendvpd	ymm5, ymm5, ymm2, ymm10
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm5
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_464
# %bb.465:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_466:
	vmovsd	xmm0, qword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero
	vmovsd	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = mem[0],zero
	jmp	.LBB4_468
.LBB4_467:                              #   in Loop: Header=BB4_468 Depth=1
	vmovsd	qword ptr [r8 + 8*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_468:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	vmovapd	xmm2, xmm0
	jne	.LBB4_470
# %bb.469:                              #   in Loop: Header=BB4_468 Depth=1
	vxorpd	xmm2, xmm2, xmm2
.LBB4_470:                              #   in Loop: Header=BB4_468 Depth=1
	vmovapd	xmm3, xmm1
	jg	.LBB4_467
# %bb.471:                              #   in Loop: Header=BB4_468 Depth=1
	vmovapd	xmm3, xmm2
	jmp	.LBB4_467
.LBB4_475:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_476:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm3, xmmword ptr [rcx + 4*rsi]
	vmovdqu	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	vmovdqu	xmm5, xmmword ptr [rcx + 4*rsi + 32]
	vmovdqu	xmm6, xmmword ptr [rcx + 4*rsi + 48]
	vpcmpgtd	xmm7, xmm3, xmm0
	vpmovsxdq	ymm9, xmm7
	vpcmpgtd	xmm1, xmm4, xmm0
	vpmovsxdq	ymm10, xmm1
	vpcmpgtd	xmm7, xmm5, xmm0
	vpmovsxdq	ymm7, xmm7
	vpcmpgtd	xmm1, xmm6, xmm0
	vpmovsxdq	ymm1, xmm1
	vpcmpeqd	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqd	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqd	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vcvtdq2pd	ymm5, xmm5
	vpcmpeqd	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vcvtdq2pd	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_476
# %bb.477:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_478:
	vmovsd	xmm0, qword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero
	vmovsd	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = mem[0],zero
	jmp	.LBB4_480
.LBB4_479:                              #   in Loop: Header=BB4_480 Depth=1
	vmovsd	qword ptr [r8 + 8*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_480:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	vmovapd	xmm2, xmm0
	jne	.LBB4_482
# %bb.481:                              #   in Loop: Header=BB4_480 Depth=1
	vxorpd	xmm2, xmm2, xmm2
.LBB4_482:                              #   in Loop: Header=BB4_480 Depth=1
	vmovapd	xmm3, xmm1
	jg	.LBB4_479
# %bb.483:                              #   in Loop: Header=BB4_480 Depth=1
	vmovapd	xmm3, xmm2
	jmp	.LBB4_479
.LBB4_490:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB4_893
# %bb.491:
	mov	r14, r9
	and	r14, -2
	neg	r14
	xor	edi, edi
	vbroadcastsd	ymm0, qword ptr [rip + .LCPI4_0] # ymm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vxorpd	xmm1, xmm1, xmm1
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	vmovsd	xmm3, qword ptr [rip + .LCPI4_3] # xmm3 = mem[0],zero
.LBB4_492:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm4, ymmword ptr [rcx + 8*rdi]
	vcmpunordpd	ymm5, ymm4, ymm1
	vandpd	ymm6, ymm4, ymm0
	vorpd	ymm6, ymm2, ymm6
	vcmpneqpd	ymm7, ymm4, ymm1
	vandpd	ymm6, ymm7, ymm6
	vblendvpd	ymm4, ymm6, ymm4, ymm5
	vsubsd	xmm5, xmm4, xmm3
	vcvttsd2si	rbx, xmm5
	xor	rbx, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rbx
	vpermilpd	xmm5, xmm4, 1           # xmm5 = xmm4[1,0]
	vsubsd	xmm6, xmm5, xmm3
	vcvttsd2si	rbx, xmm6
	xor	rbx, r11
	vcvttsd2si	rax, xmm5
	vucomisd	xmm5, xmm3
	vmovq	xmm5, rdx
	cmovae	rax, rbx
	vmovq	xmm6, rax
	vextractf128	xmm4, ymm4, 1
	vsubsd	xmm7, xmm4, xmm3
	vcvttsd2si	rax, xmm7
	vpunpcklqdq	xmm5, xmm5, xmm6        # xmm5 = xmm5[0],xmm6[0]
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	vpermilpd	xmm4, xmm4, 1           # xmm4 = xmm4[1,0]
	vsubsd	xmm6, xmm4, xmm3
	vcvttsd2si	rax, xmm6
	vmovq	xmm6, rdx
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	vmovq	xmm4, rdx
	vpunpcklqdq	xmm4, xmm6, xmm4        # xmm4 = xmm6[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + 8*rdi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + 8*rdi], xmm5
	vmovupd	ymm4, ymmword ptr [rcx + 8*rdi + 32]
	vcmpunordpd	ymm5, ymm4, ymm1
	vandpd	ymm6, ymm4, ymm0
	vorpd	ymm6, ymm2, ymm6
	vcmpneqpd	ymm7, ymm4, ymm1
	vandpd	ymm6, ymm7, ymm6
	vblendvpd	ymm4, ymm6, ymm4, ymm5
	vsubsd	xmm5, xmm4, xmm3
	vcvttsd2si	rax, xmm5
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	vpermilpd	xmm5, xmm4, 1           # xmm5 = xmm4[1,0]
	vsubsd	xmm6, xmm5, xmm3
	vcvttsd2si	rax, xmm6
	xor	rax, r11
	vcvttsd2si	rbx, xmm5
	vucomisd	xmm5, xmm3
	cmovae	rbx, rax
	vmovq	xmm5, rdx
	vmovq	xmm6, rbx
	vpunpcklqdq	xmm5, xmm5, xmm6        # xmm5 = xmm5[0],xmm6[0]
	vextractf128	xmm4, ymm4, 1
	vsubsd	xmm6, xmm4, xmm3
	vcvttsd2si	rax, xmm6
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	vmovq	xmm6, rdx
	vpermilpd	xmm4, xmm4, 1           # xmm4 = xmm4[1,0]
	vsubsd	xmm7, xmm4, xmm3
	vcvttsd2si	rax, xmm7
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	vmovq	xmm4, rdx
	vpunpcklqdq	xmm4, xmm6, xmm4        # xmm4 = xmm6[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + 8*rdi + 48], xmm4
	vmovdqu	xmmword ptr [r8 + 8*rdi + 32], xmm5
	add	rdi, 8
	add	r14, 2
	jne	.LBB4_492
	jmp	.LBB4_894
.LBB4_493:
	mov	edx, r10d
	and	edx, -4
	lea	rax, [rdx - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB4_899
# %bb.494:
	mov	r14, r9
	and	r14, -2
	neg	r14
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	xmm1, dword ptr [rip + .LCPI4_6] # xmm1 = [1,1,1,1]
	vmovss	xmm2, dword ptr [rip + .LCPI4_7] # xmm2 = mem[0],zero,zero,zero
	movabs	r11, -9223372036854775808
.LBB4_495:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm3, xmmword ptr [rcx + 4*rsi]
	vcmpordps	xmm4, xmm3, xmm0
	vpsrad	xmm5, xmm3, 31
	vpor	xmm5, xmm5, xmm1
	vcvtdq2ps	xmm5, xmm5
	vcmpneqps	xmm6, xmm3, xmm0
	vandps	xmm5, xmm6, xmm5
	vblendvps	xmm3, xmm3, xmm5, xmm4
	vsubss	xmm4, xmm3, xmm2
	vcvttss2si	rax, xmm4
	xor	rax, r11
	vcvttss2si	rbx, xmm3
	vucomiss	xmm3, xmm2
	cmovae	rbx, rax
	vmovq	xmm4, rbx
	vmovshdup	xmm5, xmm3              # xmm5 = xmm3[1,1,3,3]
	vsubss	xmm6, xmm5, xmm2
	vcvttss2si	rax, xmm6
	xor	rax, r11
	vcvttss2si	rbx, xmm5
	vucomiss	xmm5, xmm2
	cmovae	rbx, rax
	vpermilps	xmm5, xmm3, 231         # xmm5 = xmm3[3,1,2,3]
	vsubss	xmm6, xmm5, xmm2
	vcvttss2si	rax, xmm6
	vmovq	xmm6, rbx
	xor	rax, r11
	vcvttss2si	rbx, xmm5
	vucomiss	xmm5, xmm2
	vpunpcklqdq	xmm4, xmm4, xmm6        # xmm4 = xmm4[0],xmm6[0]
	cmovae	rbx, rax
	vpermilpd	xmm3, xmm3, 1           # xmm3 = xmm3[1,0]
	vsubss	xmm5, xmm3, xmm2
	vcvttss2si	rax, xmm5
	xor	rax, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm2
	vmovq	xmm3, rbx
	cmovae	rdi, rax
	vmovq	xmm5, rdi
	vpunpcklqdq	xmm3, xmm5, xmm3        # xmm3 = xmm5[0],xmm3[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm3
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm4
	vmovups	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	vcmpordps	xmm4, xmm3, xmm0
	vpsrad	xmm5, xmm3, 31
	vpor	xmm5, xmm5, xmm1
	vcvtdq2ps	xmm5, xmm5
	vcmpneqps	xmm6, xmm3, xmm0
	vandps	xmm5, xmm6, xmm5
	vblendvps	xmm3, xmm3, xmm5, xmm4
	vsubss	xmm4, xmm3, xmm2
	vcvttss2si	rax, xmm4
	xor	rax, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm2
	cmovae	rdi, rax
	vmovshdup	xmm4, xmm3              # xmm4 = xmm3[1,1,3,3]
	vsubss	xmm5, xmm4, xmm2
	vcvttss2si	rax, xmm5
	xor	rax, r11
	vcvttss2si	rbx, xmm4
	vucomiss	xmm4, xmm2
	cmovae	rbx, rax
	vmovq	xmm4, rdi
	vmovq	xmm5, rbx
	vpunpcklqdq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0]
	vpermilps	xmm5, xmm3, 231         # xmm5 = xmm3[3,1,2,3]
	vsubss	xmm6, xmm5, xmm2
	vcvttss2si	rax, xmm6
	xor	rax, r11
	vcvttss2si	rdi, xmm5
	vucomiss	xmm5, xmm2
	cmovae	rdi, rax
	vmovq	xmm5, rdi
	vpermilpd	xmm3, xmm3, 1           # xmm3 = xmm3[1,0]
	vsubss	xmm6, xmm3, xmm2
	vcvttss2si	rax, xmm6
	xor	rax, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm2
	cmovae	rdi, rax
	vmovq	xmm3, rdi
	vpunpcklqdq	xmm3, xmm3, xmm5        # xmm3 = xmm3[0],xmm5[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 48], xmm3
	vmovdqu	xmmword ptr [r8 + 8*rsi + 32], xmm4
	add	rsi, 8
	add	r14, 2
	jne	.LBB4_495
	jmp	.LBB4_900
.LBB4_636:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	xmm2, xmmword ptr [rip + .LCPI4_16] # xmm2 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
.LBB4_637:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	ymm3, ymm0, ymmword ptr [rcx + 4*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpacksswb	xmm3, xmm3, xmm3
	vpand	xmm3, xmm3, xmm2
	vpcmpeqd	ymm4, ymm0, ymmword ptr [rcx + 4*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpacksswb	xmm4, xmm4, xmm4
	vpcmpeqd	ymm5, ymm0, ymmword ptr [rcx + 4*rsi + 64]
	vpand	xmm4, xmm4, xmm2
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpacksswb	xmm5, xmm5, xmm5
	vpand	xmm5, xmm5, xmm2
	vpcmpeqd	ymm6, ymm0, ymmword ptr [rcx + 4*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpacksswb	xmm6, xmm6, xmm6
	vpand	xmm6, xmm6, xmm2
	vinserti128	ymm5, ymm5, xmm6, 1
	vinserti128	ymm3, ymm3, xmm4, 1
	vpunpcklqdq	ymm3, ymm3, ymm5        # ymm3 = ymm3[0],ymm5[0],ymm3[2],ymm5[2]
	vpermq	ymm3, ymm3, 216                 # ymm3 = ymm3[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + rsi], ymm3
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_637
# %bb.638:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_639
.LBB4_643:
	mov	r11d, r10d
	and	r11d, -128
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI4_19] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_644:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + rsi + 32]
	vmovdqu	ymm5, ymmword ptr [rcx + rsi + 64]
	vmovdqu	ymm6, ymmword ptr [rcx + rsi + 96]
	vpcmpeqb	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqb	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqb	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqb	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtb	ymm3, ymm2, ymm3
	vpcmpgtb	ymm4, ymm2, ymm4
	vpcmpgtb	ymm5, ymm2, ymm5
	vpcmpgtb	ymm6, ymm2, ymm6
	vpblendvb	ymm3, ymm2, ymm7, ymm3
	vpblendvb	ymm4, ymm2, ymm8, ymm4
	vpblendvb	ymm5, ymm2, ymm9, ymm5
	vpblendvb	ymm6, ymm2, ymm10, ymm6
	vmovdqu	ymmword ptr [r8 + rsi], ymm3
	vmovdqu	ymmword ptr [r8 + rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + rsi + 96], ymm6
	sub	rsi, -128
	cmp	r11, rsi
	jne	.LBB4_644
# %bb.645:
	cmp	r11, r10
	je	.LBB4_938
	jmp	.LBB4_646
.LBB4_651:
	mov	edx, r11d
	and	edx, -64
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vmovdqa	ymm9, ymmword ptr [rip + .LCPI4_17] # ymm9 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_652:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm3, xmmword ptr [rcx + rsi]
	vmovdqu	xmm4, xmmword ptr [rcx + rsi + 16]
	vmovdqu	xmm5, xmmword ptr [rcx + rsi + 32]
	vmovdqu	xmm6, xmmword ptr [rcx + rsi + 48]
	vpcmpgtb	xmm7, xmm3, xmm0
	vpmovsxbw	ymm10, xmm7
	vpcmpgtb	xmm1, xmm4, xmm0
	vpmovsxbw	ymm1, xmm1
	vpcmpgtb	xmm2, xmm5, xmm0
	vpmovsxbw	ymm2, xmm2
	vpcmpgtb	xmm7, xmm6, xmm0
	vpmovsxbw	ymm7, xmm7
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxbw	ymm3, xmm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxbw	ymm4, xmm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxbw	ymm5, xmm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxbw	ymm6, xmm6
	vpblendvb	ymm3, ymm3, ymm9, ymm10
	vpblendvb	ymm1, ymm4, ymm9, ymm1
	vpblendvb	ymm2, ymm5, ymm9, ymm2
	vpblendvb	ymm4, ymm6, ymm9, ymm7
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 2*rsi + 32], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rsi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rsi + 96], ymm4
	add	rsi, 64
	cmp	rdx, rsi
	jne	.LBB4_652
# %bb.653:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_654
.LBB4_659:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	xmm2, xmmword ptr [rip + .LCPI4_14] # xmm2 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_660:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpackssdw	xmm3, xmm3, xmm3
	vpacksswb	xmm3, xmm3, xmm3
	vpand	xmm3, xmm3, xmm2
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpackssdw	xmm4, xmm4, xmm4
	vpacksswb	xmm4, xmm4, xmm4
	vpand	xmm4, xmm4, xmm2
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpunpckldq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0],xmm3[1],xmm4[1]
	vpxor	ymm4, ymm5, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpackssdw	xmm4, xmm4, xmm4
	vpacksswb	xmm4, xmm4, xmm4
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpand	xmm4, xmm4, xmm2
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpackssdw	xmm5, xmm5, xmm5
	vpacksswb	xmm5, xmm5, xmm5
	vpand	xmm5, xmm5, xmm2
	vpunpckldq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0],xmm4[1],xmm5[1]
	vpunpcklqdq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + rsi], xmm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_660
# %bb.661:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_662
.LBB4_666:
	mov	edx, eax
	and	edx, -64
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	xmm2, xmmword ptr [rip + .LCPI4_18] # xmm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_667:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqw	ymm3, ymm0, ymmword ptr [rcx + 2*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpacksswb	xmm3, xmm3, xmm4
	vpand	xmm3, xmm3, xmm2
	vpcmpeqw	ymm4, ymm0, ymmword ptr [rcx + 2*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpacksswb	xmm4, xmm4, xmm5
	vpand	xmm4, xmm4, xmm2
	vpcmpeqw	ymm5, ymm0, ymmword ptr [rcx + 2*rsi + 64]
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpacksswb	xmm5, xmm5, xmm6
	vpand	xmm5, xmm5, xmm2
	vpcmpeqw	ymm6, ymm0, ymmword ptr [rcx + 2*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpacksswb	xmm6, xmm6, xmm7
	vpand	xmm6, xmm6, xmm2
	vmovdqu	xmmword ptr [r8 + rsi], xmm3
	vmovdqu	xmmword ptr [r8 + rsi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + rsi + 32], xmm5
	vmovdqu	xmmword ptr [r8 + rsi + 48], xmm6
	add	rsi, 64
	cmp	rdx, rsi
	jne	.LBB4_667
# %bb.668:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_669
.LBB4_673:
	mov	edx, eax
	and	edx, -32
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_921
# %bb.674:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
	vmovdqa	ymm1, ymmword ptr [rip + .LCPI4_17] # ymm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_675:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqw	ymm3, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vpandn	ymm3, ymm3, ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm3
	vpcmpeqw	ymm2, ymm0, ymmword ptr [rcx + 2*rdi + 64]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqw	ymm3, ymm0, ymmword ptr [rcx + 2*rdi + 96]
	vpandn	ymm3, ymm3, ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi + 96], ymm3
	add	rdi, 64
	add	rsi, 2
	jne	.LBB4_675
	jmp	.LBB4_922
.LBB4_676:
	mov	r11d, r10d
	and	r11d, -64
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm8, ymm8, ymm8
	vmovdqa	xmm9, xmmword ptr [rip + .LCPI4_18] # xmm9 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_677:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rcx + 2*rsi]
	vmovdqu	ymm5, ymmword ptr [rcx + 2*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 2*rsi + 64]
	vmovdqu	ymm7, ymmword ptr [rcx + 2*rsi + 96]
	vpcmpgtw	ymm3, ymm4, ymm0
	vextracti128	xmm1, ymm3, 1
	vpacksswb	xmm10, xmm3, xmm1
	vpcmpgtw	ymm1, ymm5, ymm0
	vextracti128	xmm2, ymm1, 1
	vpacksswb	xmm11, xmm1, xmm2
	vpcmpgtw	ymm2, ymm6, ymm0
	vextracti128	xmm3, ymm2, 1
	vpacksswb	xmm2, xmm2, xmm3
	vpcmpgtw	ymm3, ymm7, ymm0
	vextracti128	xmm1, ymm3, 1
	vpacksswb	xmm1, xmm3, xmm1
	vpcmpeqw	ymm3, ymm4, ymm0
	vpxor	ymm3, ymm8, ymm3
	vextracti128	xmm4, ymm3, 1
	vpacksswb	xmm3, xmm3, xmm4
	vpcmpeqw	ymm4, ymm5, ymm0
	vpxor	ymm4, ymm8, ymm4
	vextracti128	xmm5, ymm4, 1
	vpacksswb	xmm4, xmm4, xmm5
	vpcmpeqw	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm8, ymm5
	vextracti128	xmm6, ymm5, 1
	vpacksswb	xmm5, xmm5, xmm6
	vpcmpeqw	ymm6, ymm7, ymm0
	vpxor	ymm6, ymm8, ymm6
	vextracti128	xmm7, ymm6, 1
	vpacksswb	xmm6, xmm6, xmm7
	vpblendvb	xmm3, xmm3, xmm9, xmm10
	vpblendvb	xmm4, xmm4, xmm9, xmm11
	vpblendvb	xmm2, xmm5, xmm9, xmm2
	vpblendvb	xmm1, xmm6, xmm9, xmm1
	vmovdqu	xmmword ptr [r8 + rsi], xmm3
	vmovdqu	xmmword ptr [r8 + rsi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + rsi + 32], xmm2
	vmovdqu	xmmword ptr [r8 + rsi + 48], xmm1
	add	rsi, 64
	cmp	r11, rsi
	jne	.LBB4_677
# %bb.678:
	cmp	r11, r10
	je	.LBB4_938
	jmp	.LBB4_679
.LBB4_684:
	mov	edx, r11d
	and	edx, -32
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_929
# %bb.685:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI4_17] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_686:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + 2*rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + 2*rsi + 32]
	vpcmpeqw	ymm5, ymm3, ymm0
	vpxor	ymm5, ymm5, ymm1
	vpcmpeqw	ymm6, ymm4, ymm0
	vpxor	ymm6, ymm6, ymm1
	vpcmpgtw	ymm3, ymm2, ymm3
	vpcmpgtw	ymm4, ymm2, ymm4
	vpblendvb	ymm3, ymm2, ymm5, ymm3
	vpblendvb	ymm4, ymm2, ymm6, ymm4
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 2*rsi + 32], ymm4
	vmovdqu	ymm3, ymmword ptr [rcx + 2*rsi + 64]
	vmovdqu	ymm4, ymmword ptr [rcx + 2*rsi + 96]
	vpcmpeqw	ymm5, ymm3, ymm0
	vpxor	ymm5, ymm5, ymm1
	vpcmpeqw	ymm6, ymm4, ymm0
	vpxor	ymm6, ymm6, ymm1
	vpcmpgtw	ymm3, ymm2, ymm3
	vpcmpgtw	ymm4, ymm2, ymm4
	vpblendvb	ymm3, ymm2, ymm5, ymm3
	vpblendvb	ymm4, ymm2, ymm6, ymm4
	vmovdqu	ymmword ptr [r8 + 2*rsi + 64], ymm3
	vmovdqu	ymmword ptr [r8 + 2*rsi + 96], ymm4
	add	rsi, 64
	add	rdi, 2
	jne	.LBB4_686
	jmp	.LBB4_930
.LBB4_687:
	mov	r11d, r10d
	and	r11d, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm9, ymm9, ymm9
	vmovdqa	xmm11, xmmword ptr [rip + .LCPI4_14] # xmm11 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_688:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm10, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm8, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpgtq	ymm1, ymm10, ymm0
	vextracti128	xmm3, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm3
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm12, xmm1, xmm1
	vpcmpgtq	ymm1, ymm8, ymm0
	vextracti128	xmm5, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm5
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm13, xmm1, xmm1
	vpcmpgtq	ymm1, ymm6, ymm0
	vextracti128	xmm7, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm7
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm7, xmm1, xmm1
	vpcmpgtq	ymm1, ymm4, ymm0
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm1, xmm1, xmm1
	vpcmpeqq	ymm2, ymm10, ymm0
	vpxor	ymm2, ymm9, ymm2
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vpackssdw	xmm2, xmm2, xmm2
	vpacksswb	xmm2, xmm2, xmm2
	vpcmpeqq	ymm3, ymm8, ymm0
	vpxor	ymm3, ymm9, ymm3
	vextracti128	xmm5, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm5
	vpackssdw	xmm3, xmm3, xmm3
	vpacksswb	xmm3, xmm3, xmm3
	vpcmpeqq	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm9, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpackssdw	xmm5, xmm5, xmm5
	vpacksswb	xmm5, xmm5, xmm5
	vpcmpeqq	ymm4, ymm4, ymm0
	vpxor	ymm4, ymm9, ymm4
	vextracti128	xmm6, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm6
	vpackssdw	xmm4, xmm4, xmm4
	vpacksswb	xmm4, xmm4, xmm4
	vpblendvb	xmm2, xmm2, xmm11, xmm12
	vpblendvb	xmm3, xmm3, xmm11, xmm13
	vpblendvb	xmm5, xmm5, xmm11, xmm7
	vpunpckldq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0],xmm2[1],xmm3[1]
	vpblendvb	xmm1, xmm4, xmm11, xmm1
	vpunpckldq	xmm1, xmm5, xmm1        # xmm1 = xmm5[0],xmm1[0],xmm5[1],xmm1[1]
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovdqu	xmmword ptr [r8 + rsi], xmm1
	add	rsi, 16
	cmp	r11, rsi
	jne	.LBB4_688
# %bb.689:
	cmp	r11, r10
	je	.LBB4_938
	jmp	.LBB4_690
.LBB4_695:
	mov	edx, eax
	and	edx, -128
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vmovdqa	ymm1, ymmword ptr [rip + .LCPI4_19] # ymm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_696:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqb	ymm2, ymm0, ymmword ptr [rcx + rsi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqb	ymm3, ymm0, ymmword ptr [rcx + rsi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqb	ymm4, ymm0, ymmword ptr [rcx + rsi + 64]
	vpcmpeqb	ymm5, ymm0, ymmword ptr [rcx + rsi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [r8 + rsi], ymm2
	vmovdqu	ymmword ptr [r8 + rsi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + rsi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + rsi + 96], ymm5
	sub	rsi, -128
	cmp	rdx, rsi
	jne	.LBB4_696
# %bb.697:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_698
.LBB4_702:
	mov	edx, eax
	and	edx, -64
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI4_17] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_703:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqb	xmm3, xmm0, xmmword ptr [rcx + rsi]
	vpxor	xmm3, xmm3, xmm1
	vpmovzxbw	ymm3, xmm3              # ymm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero,xmm3[8],zero,xmm3[9],zero,xmm3[10],zero,xmm3[11],zero,xmm3[12],zero,xmm3[13],zero,xmm3[14],zero,xmm3[15],zero
	vpcmpeqb	xmm4, xmm0, xmmword ptr [rcx + rsi + 16]
	vpand	ymm3, ymm3, ymm2
	vpxor	xmm4, xmm4, xmm1
	vpmovzxbw	ymm4, xmm4              # ymm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero,xmm4[8],zero,xmm4[9],zero,xmm4[10],zero,xmm4[11],zero,xmm4[12],zero,xmm4[13],zero,xmm4[14],zero,xmm4[15],zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqb	xmm5, xmm0, xmmword ptr [rcx + rsi + 32]
	vpxor	xmm5, xmm5, xmm1
	vpmovzxbw	ymm5, xmm5              # ymm5 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero,xmm5[8],zero,xmm5[9],zero,xmm5[10],zero,xmm5[11],zero,xmm5[12],zero,xmm5[13],zero,xmm5[14],zero,xmm5[15],zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqb	xmm6, xmm0, xmmword ptr [rcx + rsi + 48]
	vpxor	xmm6, xmm6, xmm1
	vpmovzxbw	ymm6, xmm6              # ymm6 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero,xmm6[8],zero,xmm6[9],zero,xmm6[10],zero,xmm6[11],zero,xmm6[12],zero,xmm6[13],zero,xmm6[14],zero,xmm6[15],zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 2*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 2*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 2*rsi + 96], ymm6
	add	rsi, 64
	cmp	rdx, rsi
	jne	.LBB4_703
# %bb.704:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_705
.LBB4_709:
	mov	r11d, r10d
	and	r11d, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm9, ymm9, ymm9
	vmovdqa	xmm10, xmmword ptr [rip + .LCPI4_16] # xmm10 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
.LBB4_710:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm7, ymmword ptr [rcx + 4*rsi]
	vmovdqu	ymm8, ymmword ptr [rcx + 4*rsi + 32]
	vmovdqu	ymm6, ymmword ptr [rcx + 4*rsi + 64]
	vmovdqu	ymm4, ymmword ptr [rcx + 4*rsi + 96]
	vpcmpgtd	ymm3, ymm7, ymm0
	vextracti128	xmm5, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm5
	vpacksswb	xmm11, xmm3, xmm3
	vpcmpgtd	ymm5, ymm8, ymm0
	vextracti128	xmm1, ymm5, 1
	vpackssdw	xmm1, xmm5, xmm1
	vpacksswb	xmm12, xmm1, xmm1
	vpcmpgtd	ymm1, ymm6, ymm0
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vpacksswb	xmm1, xmm1, xmm1
	vpcmpgtd	ymm2, ymm4, ymm0
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vpacksswb	xmm2, xmm2, xmm2
	vpcmpeqd	ymm3, ymm7, ymm0
	vpxor	ymm3, ymm9, ymm3
	vextracti128	xmm7, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm7
	vpacksswb	xmm3, xmm3, xmm3
	vpcmpeqd	ymm7, ymm8, ymm0
	vpxor	ymm7, ymm9, ymm7
	vextracti128	xmm5, ymm7, 1
	vpackssdw	xmm5, xmm7, xmm5
	vpacksswb	xmm5, xmm5, xmm5
	vpcmpeqd	ymm6, ymm6, ymm0
	vpxor	ymm6, ymm9, ymm6
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpacksswb	xmm6, xmm6, xmm6
	vpcmpeqd	ymm4, ymm4, ymm0
	vpxor	ymm4, ymm9, ymm4
	vextracti128	xmm7, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm7
	vpacksswb	xmm4, xmm4, xmm4
	vpblendvb	xmm3, xmm3, xmm10, xmm11
	vpblendvb	xmm5, xmm5, xmm10, xmm12
	vpblendvb	xmm1, xmm6, xmm10, xmm1
	vpblendvb	xmm2, xmm4, xmm10, xmm2
	vinserti128	ymm1, ymm1, xmm2, 1
	vinserti128	ymm2, ymm3, xmm5, 1
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + rsi], ymm1
	add	rsi, 32
	cmp	r11, rsi
	jne	.LBB4_710
# %bb.711:
	cmp	r11, r10
	je	.LBB4_938
	jmp	.LBB4_712
.LBB4_717:
	mov	edx, r11d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_718:                              # =>This Inner Loop Header: Depth=1
	vmovd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	vmovd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	vmovd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	vmovd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	vpcmpgtb	xmm7, xmm3, xmm0
	vpmovsxbq	ymm9, xmm7
	vpcmpgtb	xmm1, xmm4, xmm0
	vpmovsxbq	ymm10, xmm1
	vpcmpgtb	xmm7, xmm5, xmm0
	vpmovsxbq	ymm7, xmm7
	vpcmpgtb	xmm1, xmm6, xmm0
	vpmovsxbq	ymm1, xmm1
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxbq	ymm3, xmm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxbq	ymm4, xmm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxbq	ymm5, xmm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxbq	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_718
# %bb.719:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_720
.LBB4_725:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastq	ymm1, qword ptr [rip + .LCPI4_12] # ymm1 = [1,1,1,1]
.LBB4_726:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm2, ymm0, ymmword ptr [rcx + 8*rsi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [r8 + 8*rsi], ymm2
	vmovdqu	ymmword ptr [r8 + 8*rsi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rsi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rsi + 96], ymm5
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_726
# %bb.727:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_728
.LBB4_732:
	mov	edx, r11d
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_733:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpeqq	ymm7, ymm3, ymm0
	vpxor	ymm7, ymm7, ymm1
	vpcmpeqq	ymm8, ymm4, ymm0
	vpxor	ymm8, ymm8, ymm1
	vpcmpeqq	ymm9, ymm5, ymm0
	vpxor	ymm9, ymm9, ymm1
	vpcmpeqq	ymm10, ymm6, ymm0
	vpxor	ymm10, ymm10, ymm1
	vpcmpgtq	ymm3, ymm2, ymm3
	vpcmpgtq	ymm4, ymm2, ymm4
	vpcmpgtq	ymm5, ymm2, ymm5
	vpcmpgtq	ymm6, ymm2, ymm6
	vblendvpd	ymm3, ymm2, ymm7, ymm3
	vblendvpd	ymm4, ymm2, ymm8, ymm4
	vblendvpd	ymm5, ymm2, ymm9, ymm5
	vblendvpd	ymm6, ymm2, ymm10, ymm6
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_733
# %bb.734:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_735
.LBB4_740:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI4_12] # ymm2 = [1,1,1,1]
.LBB4_741:                              # =>This Inner Loop Header: Depth=1
	vmovd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	vmovd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	vmovd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	vmovd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxbq	ymm3, xmm3              # ymm3 = xmm3[0],zero,zero,zero,zero,zero,zero,zero,xmm3[1],zero,zero,zero,zero,zero,zero,zero,xmm3[2],zero,zero,zero,zero,zero,zero,zero,xmm3[3],zero,zero,zero,zero,zero,zero,zero
	vpand	ymm3, ymm3, ymm2
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxbq	ymm4, xmm4              # ymm4 = xmm4[0],zero,zero,zero,zero,zero,zero,zero,xmm4[1],zero,zero,zero,zero,zero,zero,zero,xmm4[2],zero,zero,zero,zero,zero,zero,zero,xmm4[3],zero,zero,zero,zero,zero,zero,zero
	vpand	ymm4, ymm4, ymm2
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxbq	ymm5, xmm5              # ymm5 = xmm5[0],zero,zero,zero,zero,zero,zero,zero,xmm5[1],zero,zero,zero,zero,zero,zero,zero,xmm5[2],zero,zero,zero,zero,zero,zero,zero,xmm5[3],zero,zero,zero,zero,zero,zero,zero
	vpand	ymm5, ymm5, ymm2
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxbq	ymm6, xmm6              # ymm6 = xmm6[0],zero,zero,zero,zero,zero,zero,zero,xmm6[1],zero,zero,zero,zero,zero,zero,zero,xmm6[2],zero,zero,zero,zero,zero,zero,zero,xmm6[3],zero,zero,zero,zero,zero,zero,zero
	vpand	ymm6, ymm6, ymm2
	vmovdqu	ymmword ptr [r8 + 8*rsi], ymm3
	vmovdqu	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovdqu	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovdqu	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_741
# %bb.742:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_743
.LBB4_496:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_497:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvttpd2dq	xmm3, ymm3
	vcvttpd2dq	xmm4, ymm4
	vcvttpd2dq	xmm5, ymm5
	vcvttpd2dq	xmm6, ymm6
	vinsertf128	ymm5, ymm5, xmm6, 1
	vpackusdw	ymm5, ymm5, ymm0
	vinsertf128	ymm3, ymm3, xmm4, 1
	vpackusdw	ymm3, ymm3, ymm0
	vpunpcklqdq	ymm3, ymm3, ymm5        # ymm3 = ymm3[0],ymm5[0],ymm3[2],ymm5[2]
	vpermq	ymm3, ymm3, 216                 # ymm3 = ymm3[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_497
# %bb.498:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_499:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_500:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_500
	jmp	.LBB4_938
.LBB4_501:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_502:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvttpd2dq	xmm3, ymm3
	vcvttpd2dq	xmm4, ymm4
	vcvttpd2dq	xmm5, ymm5
	vcvttpd2dq	xmm6, ymm6
	vinsertf128	ymm5, ymm5, xmm6, 1
	vpackssdw	ymm5, ymm5, ymm0
	vinsertf128	ymm3, ymm3, xmm4, 1
	vpackssdw	ymm3, ymm3, ymm0
	vpunpcklqdq	ymm3, ymm3, ymm5        # ymm3 = ymm3[0],ymm5[0],ymm3[2],ymm5[2]
	vpermq	ymm3, ymm3, 216                 # ymm3 = ymm3[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_502
# %bb.503:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_504:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_505:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_505
	jmp	.LBB4_938
.LBB4_506:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_507:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vandps	ymm13, ymm14, ymm13
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vblendvps	ymm5, ymm5, ymm13, ymm9
	vcvttps2dq	ymm2, ymm2
	vextracti128	xmm6, ymm2, 1
	vpackusdw	xmm2, xmm2, xmm6
	vcvttps2dq	ymm3, ymm3
	vextracti128	xmm6, ymm3, 1
	vpackusdw	xmm3, xmm3, xmm6
	vcvttps2dq	ymm4, ymm4
	vextracti128	xmm6, ymm4, 1
	vpackusdw	xmm4, xmm4, xmm6
	vcvttps2dq	ymm5, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackusdw	xmm5, xmm5, xmm6
	vmovdqu	xmmword ptr [r8 + 2*rsi], xmm2
	vmovdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
	vmovdqu	xmmword ptr [r8 + 2*rsi + 32], xmm4
	vmovdqu	xmmword ptr [r8 + 2*rsi + 48], xmm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_507
# %bb.508:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_509:
	vxorps	xmm0, xmm0, xmm0
.LBB4_510:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_512
# %bb.511:                              #   in Loop: Header=BB4_510 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_512:                              #   in Loop: Header=BB4_510 Depth=1
	vcvttss2si	esi, xmm1
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_510
	jmp	.LBB4_938
.LBB4_513:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_514:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vandps	ymm13, ymm14, ymm13
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vblendvps	ymm5, ymm5, ymm13, ymm9
	vcvttps2dq	ymm2, ymm2
	vextracti128	xmm6, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm6
	vcvttps2dq	ymm3, ymm3
	vextracti128	xmm6, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm6
	vcvttps2dq	ymm4, ymm4
	vextracti128	xmm6, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm6
	vcvttps2dq	ymm5, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vmovdqu	xmmword ptr [r8 + 2*rsi], xmm2
	vmovdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
	vmovdqu	xmmword ptr [r8 + 2*rsi + 32], xmm4
	vmovdqu	xmmword ptr [r8 + 2*rsi + 48], xmm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_514
# %bb.515:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_516:
	vxorps	xmm0, xmm0, xmm0
.LBB4_517:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_519
# %bb.518:                              #   in Loop: Header=BB4_517 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_519:                              #   in Loop: Header=BB4_517 Depth=1
	vcvttss2si	esi, xmm1
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_517
	jmp	.LBB4_938
.LBB4_520:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_907
# %bb.521:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_522:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vcmpunordpd	ymm4, ymm3, ymm0
	vandpd	ymm5, ymm3, ymm1
	vorpd	ymm5, ymm2, ymm5
	vcmpneqpd	ymm6, ymm3, ymm0
	vandpd	ymm5, ymm6, ymm5
	vblendvpd	ymm3, ymm5, ymm3, ymm4
	vcvttsd2si	rbx, xmm3
	vpermilpd	xmm4, xmm3, 1           # xmm4 = xmm3[1,0]
	vcvttsd2si	rax, xmm4
	vmovq	xmm4, rbx
	vmovq	xmm5, rax
	vpunpcklqdq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0]
	vextractf128	xmm3, ymm3, 1
	vcvttsd2si	rax, xmm3
	vmovq	xmm5, rax
	vpermilpd	xmm3, xmm3, 1           # xmm3 = xmm3[1,0]
	vcvttsd2si	rax, xmm3
	vmovq	xmm3, rax
	vpunpcklqdq	xmm3, xmm5, xmm3        # xmm3 = xmm5[0],xmm3[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm3
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm4
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi + 32]
	vcmpunordpd	ymm4, ymm3, ymm0
	vandpd	ymm5, ymm3, ymm1
	vorpd	ymm5, ymm2, ymm5
	vcmpneqpd	ymm6, ymm3, ymm0
	vandpd	ymm5, ymm6, ymm5
	vblendvpd	ymm3, ymm5, ymm3, ymm4
	vcvttsd2si	rax, xmm3
	vpermilpd	xmm4, xmm3, 1           # xmm4 = xmm3[1,0]
	vcvttsd2si	rbx, xmm4
	vmovq	xmm4, rax
	vmovq	xmm5, rbx
	vpunpcklqdq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0]
	vextractf128	xmm3, ymm3, 1
	vcvttsd2si	rax, xmm3
	vmovq	xmm5, rax
	vpermilpd	xmm3, xmm3, 1           # xmm3 = xmm3[1,0]
	vcvttsd2si	rax, xmm3
	vmovq	xmm3, rax
	vpunpcklqdq	xmm3, xmm5, xmm3        # xmm3 = xmm5[0],xmm3[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 48], xmm3
	vmovdqu	xmmword ptr [r8 + 8*rsi + 32], xmm4
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_522
	jmp	.LBB4_908
.LBB4_523:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_524:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvtpd2ps	xmm3, ymm3
	vcvtpd2ps	xmm4, ymm4
	vcvtpd2ps	xmm5, ymm5
	vcvtpd2ps	xmm6, ymm6
	vmovupd	xmmword ptr [r8 + 4*rsi], xmm3
	vmovupd	xmmword ptr [r8 + 4*rsi + 16], xmm4
	vmovupd	xmmword ptr [r8 + 4*rsi + 32], xmm5
	vmovupd	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_524
# %bb.525:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_526:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_527:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvtsd2ss	xmm3, xmm3, xmm3
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_527
	jmp	.LBB4_938
.LBB4_528:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_913
# %bb.529:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	xmm1, dword ptr [rip + .LCPI4_6] # xmm1 = [1,1,1,1]
.LBB4_530:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm2, xmmword ptr [rcx + 4*rsi]
	vcmpordps	xmm3, xmm2, xmm0
	vpsrad	xmm4, xmm2, 31
	vpor	xmm4, xmm4, xmm1
	vcvtdq2ps	xmm4, xmm4
	vcmpneqps	xmm5, xmm2, xmm0
	vandps	xmm4, xmm5, xmm4
	vblendvps	xmm2, xmm2, xmm4, xmm3
	vcvttss2si	rbx, xmm2
	vmovq	xmm3, rbx
	vmovshdup	xmm4, xmm2              # xmm4 = xmm2[1,1,3,3]
	vcvttss2si	rbx, xmm4
	vmovq	xmm4, rbx
	vpermilps	xmm5, xmm2, 231         # xmm5 = xmm2[3,1,2,3]
	vcvttss2si	rbx, xmm5
	vpunpcklqdq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vpermilpd	xmm2, xmm2, 1           # xmm2 = xmm2[1,0]
	vcvttss2si	rax, xmm2
	vmovq	xmm2, rbx
	vmovq	xmm4, rax
	vpunpcklqdq	xmm2, xmm4, xmm2        # xmm2 = xmm4[0],xmm2[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm2
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm3
	vmovups	xmm2, xmmword ptr [rcx + 4*rsi + 16]
	vcmpordps	xmm3, xmm2, xmm0
	vpsrad	xmm4, xmm2, 31
	vpor	xmm4, xmm4, xmm1
	vcvtdq2ps	xmm4, xmm4
	vcmpneqps	xmm5, xmm2, xmm0
	vandps	xmm4, xmm5, xmm4
	vblendvps	xmm2, xmm2, xmm4, xmm3
	vcvttss2si	rax, xmm2
	vmovshdup	xmm3, xmm2              # xmm3 = xmm2[1,1,3,3]
	vcvttss2si	rbx, xmm3
	vmovq	xmm3, rax
	vmovq	xmm4, rbx
	vpunpcklqdq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vpermilps	xmm4, xmm2, 231         # xmm4 = xmm2[3,1,2,3]
	vcvttss2si	rax, xmm4
	vmovq	xmm4, rax
	vpermilpd	xmm2, xmm2, 1           # xmm2 = xmm2[1,0]
	vcvttss2si	rax, xmm2
	vmovq	xmm2, rax
	vpunpcklqdq	xmm2, xmm2, xmm4        # xmm2 = xmm2[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 48], xmm2
	vmovdqu	xmmword ptr [r8 + 8*rsi + 32], xmm3
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_530
	jmp	.LBB4_914
.LBB4_534:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_9] # ymm1 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_535:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqd	ymm2, ymm0, ymmword ptr [rcx + 4*rsi]
	vpandn	ymm2, ymm2, ymm1
	vpcmpeqd	ymm3, ymm0, ymmword ptr [rcx + 4*rsi + 32]
	vpandn	ymm3, ymm3, ymm1
	vpcmpeqd	ymm4, ymm0, ymmword ptr [rcx + 4*rsi + 64]
	vpcmpeqd	ymm5, ymm0, ymmword ptr [rcx + 4*rsi + 96]
	vpandn	ymm4, ymm4, ymm1
	vpandn	ymm5, ymm5, ymm1
	vmovdqu	ymmword ptr [r8 + 4*rsi], ymm2
	vmovdqu	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovdqu	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovdqu	ymmword ptr [r8 + 4*rsi + 96], ymm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_535
# %bb.536:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_537:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_539
.LBB4_538:                              #   in Loop: Header=BB4_539 Depth=1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_539:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_538
# %bb.540:                              #   in Loop: Header=BB4_539 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_538
.LBB4_544:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vpbroadcastd	xmm2, dword ptr [rip + .LCPI4_9] # xmm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_545:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqq	ymm3, ymm0, ymmword ptr [rcx + 8*rsi]
	vpxor	ymm3, ymm3, ymm1
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vpand	xmm3, xmm3, xmm2
	vpcmpeqq	ymm4, ymm0, ymmword ptr [rcx + 8*rsi + 32]
	vpxor	ymm4, ymm4, ymm1
	vextracti128	xmm5, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm5
	vpand	xmm4, xmm4, xmm2
	vpcmpeqq	ymm5, ymm0, ymmword ptr [rcx + 8*rsi + 64]
	vpxor	ymm5, ymm5, ymm1
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vpand	xmm5, xmm5, xmm2
	vpcmpeqq	ymm6, ymm0, ymmword ptr [rcx + 8*rsi + 96]
	vpxor	ymm6, ymm6, ymm1
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vpand	xmm6, xmm6, xmm2
	vmovdqu	xmmword ptr [r8 + 4*rsi], xmm3
	vmovdqu	xmmword ptr [r8 + 4*rsi + 16], xmm4
	vmovdqu	xmmword ptr [r8 + 4*rsi + 32], xmm5
	vmovdqu	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_545
# %bb.546:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_547:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_549
.LBB4_548:                              #   in Loop: Header=BB4_549 Depth=1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_549:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_548
# %bb.550:                              #   in Loop: Header=BB4_549 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_548
.LBB4_551:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_552:                              # =>This Inner Loop Header: Depth=1
	vpcmpeqw	xmm3, xmm0, xmmword ptr [rcx + 2*rsi]
	vpxor	xmm3, xmm3, xmm1
	vpmovzxwd	ymm3, xmm3              # ymm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	vpand	ymm3, ymm3, ymm2
	vcvtdq2ps	ymm3, ymm3
	vpcmpeqw	xmm4, xmm0, xmmword ptr [rcx + 2*rsi + 16]
	vpxor	xmm4, xmm4, xmm1
	vpmovzxwd	ymm4, xmm4              # ymm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	vpand	ymm4, ymm4, ymm2
	vcvtdq2ps	ymm4, ymm4
	vpcmpeqw	xmm5, xmm0, xmmword ptr [rcx + 2*rsi + 32]
	vpxor	xmm5, xmm5, xmm1
	vpmovzxwd	ymm5, xmm5              # ymm5 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	vpand	ymm5, ymm5, ymm2
	vcvtdq2ps	ymm5, ymm5
	vpcmpeqw	xmm6, xmm0, xmmword ptr [rcx + 2*rsi + 48]
	vpxor	xmm6, xmm6, xmm1
	vpmovzxwd	ymm6, xmm6              # ymm6 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	vpand	ymm6, ymm6, ymm2
	vcvtdq2ps	ymm6, ymm6
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_552
# %bb.553:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_554:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_556
.LBB4_555:                              #   in Loop: Header=BB4_556 Depth=1
	vmovd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_556:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	vmovdqa	xmm1, xmm0
	jne	.LBB4_555
# %bb.557:                              #   in Loop: Header=BB4_556 Depth=1
	vpxor	xmm1, xmm1, xmm1
	jmp	.LBB4_555
.LBB4_558:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_9] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_559:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm3, xmmword ptr [rcx + 2*rsi]
	vmovdqu	xmm4, xmmword ptr [rcx + 2*rsi + 16]
	vmovdqu	xmm5, xmmword ptr [rcx + 2*rsi + 32]
	vmovdqu	xmm6, xmmword ptr [rcx + 2*rsi + 48]
	vpcmpgtw	xmm7, xmm3, xmm0
	vpmovsxwd	ymm9, xmm7
	vpcmpgtw	xmm1, xmm4, xmm0
	vpmovsxwd	ymm10, xmm1
	vpcmpgtw	xmm7, xmm5, xmm0
	vpmovsxwd	ymm7, xmm7
	vpcmpgtw	xmm1, xmm6, xmm0
	vpmovsxwd	ymm1, xmm1
	vpcmpeqw	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxwd	ymm3, xmm3
	vcvtdq2ps	ymm3, ymm3
	vpcmpeqw	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxwd	ymm4, xmm4
	vcvtdq2ps	ymm4, ymm4
	vpcmpeqw	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxwd	ymm5, xmm5
	vcvtdq2ps	ymm5, ymm5
	vpcmpeqw	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxwd	ymm6, xmm6
	vcvtdq2ps	ymm6, ymm6
	vblendvps	ymm3, ymm3, ymm2, ymm9
	vblendvps	ymm4, ymm4, ymm2, ymm10
	vblendvps	ymm5, ymm5, ymm2, ymm7
	vblendvps	ymm1, ymm6, ymm2, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm1
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_559
# %bb.560:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_561:
	vmovss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	vmovss	xmm1, dword ptr [rip + .LCPI4_9] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_563
.LBB4_562:                              #   in Loop: Header=BB4_563 Depth=1
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_563:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	vmovaps	xmm2, xmm0
	jne	.LBB4_565
# %bb.564:                              #   in Loop: Header=BB4_563 Depth=1
	vxorps	xmm2, xmm2, xmm2
.LBB4_565:                              #   in Loop: Header=BB4_563 Depth=1
	vmovaps	xmm3, xmm1
	jg	.LBB4_562
# %bb.566:                              #   in Loop: Header=BB4_563 Depth=1
	vmovaps	xmm3, xmm2
	jmp	.LBB4_562
.LBB4_567:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm9, ymm9, ymm9
	vbroadcastss	xmm2, dword ptr [rip + .LCPI4_9] # xmm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_568:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm6, ymmword ptr [rcx + 8*rsi]
	vmovdqu	ymm7, ymmword ptr [rcx + 8*rsi + 32]
	vmovdqu	ymm8, ymmword ptr [rcx + 8*rsi + 64]
	vmovdqu	ymm4, ymmword ptr [rcx + 8*rsi + 96]
	vpcmpgtq	ymm3, ymm6, ymm0
	vextracti128	xmm5, ymm3, 1
	vpackssdw	xmm10, xmm3, xmm5
	vpcmpgtq	ymm5, ymm7, ymm0
	vextracti128	xmm1, ymm5, 1
	vpackssdw	xmm11, xmm5, xmm1
	vpcmpgtq	ymm1, ymm8, ymm0
	vextracti128	xmm3, ymm1, 1
	vpackssdw	xmm12, xmm1, xmm3
	vpcmpgtq	ymm3, ymm4, ymm0
	vextracti128	xmm5, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm5
	vpcmpeqq	ymm5, ymm6, ymm0
	vpxor	ymm5, ymm9, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vcvtdq2ps	xmm5, xmm5
	vpcmpeqq	ymm6, ymm7, ymm0
	vpxor	ymm6, ymm9, ymm6
	vextracti128	xmm7, ymm6, 1
	vpackssdw	xmm6, xmm6, xmm7
	vcvtdq2ps	xmm6, xmm6
	vpcmpeqq	ymm7, ymm8, ymm0
	vpxor	ymm7, ymm9, ymm7
	vextracti128	xmm1, ymm7, 1
	vpackssdw	xmm1, xmm7, xmm1
	vcvtdq2ps	xmm1, xmm1
	vpcmpeqq	ymm4, ymm4, ymm0
	vpxor	ymm4, ymm9, ymm4
	vextracti128	xmm7, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm7
	vcvtdq2ps	xmm4, xmm4
	vblendvps	xmm5, xmm5, xmm2, xmm10
	vblendvps	xmm6, xmm6, xmm2, xmm11
	vblendvps	xmm1, xmm1, xmm2, xmm12
	vblendvps	xmm3, xmm4, xmm2, xmm3
	vmovups	xmmword ptr [r8 + 4*rsi], xmm5
	vmovups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	vmovups	xmmword ptr [r8 + 4*rsi + 32], xmm1
	vmovups	xmmword ptr [r8 + 4*rsi + 48], xmm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_568
# %bb.569:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_570:
	vmovss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	vmovss	xmm1, dword ptr [rip + .LCPI4_9] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_572
.LBB4_571:                              #   in Loop: Header=BB4_572 Depth=1
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_572:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	vmovaps	xmm2, xmm0
	jne	.LBB4_574
# %bb.573:                              #   in Loop: Header=BB4_572 Depth=1
	vxorps	xmm2, xmm2, xmm2
.LBB4_574:                              #   in Loop: Header=BB4_572 Depth=1
	vmovaps	xmm3, xmm1
	jg	.LBB4_571
# %bb.575:                              #   in Loop: Header=BB4_572 Depth=1
	vmovaps	xmm3, xmm2
	jmp	.LBB4_571
.LBB4_579:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	ymm1, ymm1, ymm1
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_9] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_580:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rcx + 4*rsi]
	vmovdqu	ymm4, ymmword ptr [rcx + 4*rsi + 32]
	vmovdqu	ymm5, ymmword ptr [rcx + 4*rsi + 64]
	vmovdqu	ymm6, ymmword ptr [rcx + 4*rsi + 96]
	vpcmpgtd	ymm7, ymm3, ymm0
	vpcmpgtd	ymm8, ymm4, ymm0
	vpcmpgtd	ymm9, ymm5, ymm0
	vpcmpgtd	ymm10, ymm6, ymm0
	vpcmpeqd	ymm3, ymm3, ymm0
	vpxor	ymm3, ymm3, ymm1
	vcvtdq2ps	ymm3, ymm3
	vpcmpeqd	ymm4, ymm4, ymm0
	vpxor	ymm4, ymm4, ymm1
	vcvtdq2ps	ymm4, ymm4
	vpcmpeqd	ymm5, ymm5, ymm0
	vpxor	ymm5, ymm5, ymm1
	vcvtdq2ps	ymm5, ymm5
	vpcmpeqd	ymm6, ymm6, ymm0
	vpxor	ymm6, ymm6, ymm1
	vcvtdq2ps	ymm6, ymm6
	vblendvps	ymm3, ymm3, ymm2, ymm7
	vblendvps	ymm4, ymm4, ymm2, ymm8
	vblendvps	ymm5, ymm5, ymm2, ymm9
	vblendvps	ymm6, ymm6, ymm2, ymm10
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_580
# %bb.581:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_582:
	vmovss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	vmovss	xmm1, dword ptr [rip + .LCPI4_9] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_584
.LBB4_583:                              #   in Loop: Header=BB4_584 Depth=1
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_584:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	vmovaps	xmm2, xmm0
	jne	.LBB4_586
# %bb.585:                              #   in Loop: Header=BB4_584 Depth=1
	vxorps	xmm2, xmm2, xmm2
.LBB4_586:                              #   in Loop: Header=BB4_584 Depth=1
	vmovaps	xmm3, xmm1
	jg	.LBB4_583
# %bb.587:                              #   in Loop: Header=BB4_584 Depth=1
	vmovaps	xmm3, xmm2
	jmp	.LBB4_583
.LBB4_594:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_595:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvttpd2dq	xmm3, ymm3
	vcvttpd2dq	xmm4, ymm4
	vcvttpd2dq	xmm5, ymm5
	vcvttpd2dq	xmm6, ymm6
	vmovupd	xmmword ptr [r8 + 4*rsi], xmm3
	vmovupd	xmmword ptr [r8 + 4*rsi + 16], xmm4
	vmovupd	xmmword ptr [r8 + 4*rsi + 32], xmm5
	vmovupd	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_595
# %bb.596:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_597:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_598:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	esi, xmm3
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_598
	jmp	.LBB4_938
.LBB4_599:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_600:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vandps	ymm13, ymm14, ymm13
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vblendvps	ymm5, ymm5, ymm13, ymm9
	vcvttps2dq	ymm2, ymm2
	vcvttps2dq	ymm3, ymm3
	vcvttps2dq	ymm4, ymm4
	vcvttps2dq	ymm5, ymm5
	vmovups	ymmword ptr [r8 + 4*rsi], ymm2
	vmovupd	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovupd	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovupd	ymmword ptr [r8 + 4*rsi + 96], ymm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_600
# %bb.601:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_602:
	vxorps	xmm0, xmm0, xmm0
.LBB4_603:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_605
# %bb.604:                              #   in Loop: Header=BB4_603 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm15, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_605:                              #   in Loop: Header=BB4_603 Depth=1
	vcvttss2si	esi, xmm1
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_603
	jmp	.LBB4_938
.LBB4_747:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_748:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_748
# %bb.749:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_750
.LBB4_755:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_756:                              # =>This Inner Loop Header: Depth=1
	vmovd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	vmovd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	vmovd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	vmovd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	vpcmpgtb	xmm7, xmm3, xmm0
	vpmovsxbq	ymm9, xmm7
	vpcmpgtb	xmm1, xmm4, xmm0
	vpmovsxbq	ymm10, xmm1
	vpcmpgtb	xmm7, xmm5, xmm0
	vpmovsxbq	ymm7, xmm7
	vpcmpgtb	xmm1, xmm6, xmm0
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxbd	xmm3, xmm3
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxbd	xmm4, xmm4
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxbd	xmm5, xmm5
	vcvtdq2pd	ymm5, xmm5
	vpmovsxbq	ymm1, xmm1
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxbd	xmm6, xmm6
	vcvtdq2pd	ymm6, xmm6
	vblendvpd	ymm3, ymm3, ymm2, ymm9
	vblendvpd	ymm4, ymm4, ymm2, ymm10
	vblendvpd	ymm5, ymm5, ymm2, ymm7
	vblendvpd	ymm1, ymm6, ymm2, ymm1
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm1
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_756
# %bb.757:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_758
.LBB4_761:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	xmm2, dword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_762:                              # =>This Inner Loop Header: Depth=1
	vmovd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	vmovd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	vmovd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	vmovd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxbd	xmm3, xmm3              # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	vpand	xmm3, xmm3, xmm2
	vcvtdq2pd	ymm3, xmm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxbd	xmm4, xmm4              # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	vpand	xmm4, xmm4, xmm2
	vcvtdq2pd	ymm4, xmm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxbd	xmm5, xmm5              # xmm5 = xmm5[0],zero,zero,zero,xmm5[1],zero,zero,zero,xmm5[2],zero,zero,zero,xmm5[3],zero,zero,zero
	vpand	xmm5, xmm5, xmm2
	vcvtdq2pd	ymm5, xmm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxbd	xmm6, xmm6              # xmm6 = xmm6[0],zero,zero,zero,xmm6[1],zero,zero,zero,xmm6[2],zero,zero,zero,xmm6[3],zero,zero,zero
	vpand	xmm6, xmm6, xmm2
	vcvtdq2pd	ymm6, xmm6
	vmovupd	ymmword ptr [r8 + 8*rsi], ymm3
	vmovupd	ymmword ptr [r8 + 8*rsi + 32], ymm4
	vmovupd	ymmword ptr [r8 + 8*rsi + 64], ymm5
	vmovupd	ymmword ptr [r8 + 8*rsi + 96], ymm6
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_762
# %bb.763:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_764
.LBB4_780:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_781:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvttpd2dq	xmm3, ymm3
	vpackssdw	xmm3, xmm3, xmm3
	vpacksswb	xmm3, xmm3, xmm3
	vcvttpd2dq	xmm4, ymm4
	vpackssdw	xmm4, xmm4, xmm4
	vpacksswb	xmm4, xmm4, xmm4
	vcvttpd2dq	xmm5, ymm5
	vpunpckldq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0],xmm3[1],xmm4[1]
	vpackssdw	xmm4, xmm5, xmm5
	vcvttpd2dq	xmm5, ymm6
	vpacksswb	xmm4, xmm4, xmm4
	vpackssdw	xmm5, xmm5, xmm5
	vpacksswb	xmm5, xmm5, xmm5
	vpunpckldq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0],xmm4[1],xmm5[1]
	vpunpcklqdq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + rsi], xmm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_781
# %bb.782:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_783
.LBB4_788:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_789:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vandps	ymm6, ymm14, ymm13
	vblendvps	ymm5, ymm5, ymm6, ymm9
	vcvttps2dq	ymm2, ymm2
	vextracti128	xmm6, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm6
	vcvttps2dq	ymm3, ymm3
	vextracti128	xmm6, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm6
	vcvttps2dq	ymm4, ymm4
	vextracti128	xmm6, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm6
	vcvttps2dq	ymm5, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vinserti128	ymm4, ymm4, xmm5, 1
	vpacksswb	ymm4, ymm4, ymm0
	vinserti128	ymm2, ymm2, xmm3, 1
	vpacksswb	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm2, ymm2, ymm4        # ymm2 = ymm2[0],ymm4[0],ymm2[2],ymm4[2]
	vpermq	ymm2, ymm2, 216                 # ymm2 = ymm2[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + rsi], ymm2
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_789
# %bb.790:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_791
.LBB4_795:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_796:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vandps	ymm13, ymm14, ymm13
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vblendvps	ymm5, ymm5, ymm13, ymm9
	vmovups	ymmword ptr [r8 + 4*rsi], ymm2
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm5
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_796
# %bb.797:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_798
.LBB4_809:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm8, xmm8, xmm8
	vbroadcastss	ymm2, dword ptr [rip + .LCPI4_9] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_810:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + rsi]     # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + rsi + 24] # xmm6 = mem[0],zero
	vpcmpgtb	xmm7, xmm3, xmm0
	vpmovsxbd	ymm9, xmm7
	vpcmpgtb	xmm1, xmm4, xmm0
	vpmovsxbd	ymm10, xmm1
	vpcmpgtb	xmm7, xmm5, xmm0
	vpmovsxbd	ymm7, xmm7
	vpcmpgtb	xmm1, xmm6, xmm0
	vpmovsxbd	ymm1, xmm1
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm8, xmm3
	vpmovsxbd	ymm3, xmm3
	vcvtdq2ps	ymm3, ymm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm8, xmm4
	vpmovsxbd	ymm4, xmm4
	vcvtdq2ps	ymm4, ymm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm8, xmm5
	vpmovsxbd	ymm5, xmm5
	vcvtdq2ps	ymm5, ymm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm8, xmm6
	vpmovsxbd	ymm6, xmm6
	vcvtdq2ps	ymm6, ymm6
	vblendvps	ymm3, ymm3, ymm2, ymm9
	vblendvps	ymm4, ymm4, ymm2, ymm10
	vblendvps	ymm5, ymm5, ymm2, ymm7
	vblendvps	ymm1, ymm6, ymm2, ymm1
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm1
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_810
# %bb.811:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_812
.LBB4_815:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqd	xmm1, xmm1, xmm1
	vpbroadcastd	ymm2, dword ptr [rip + .LCPI4_6] # ymm2 = [1,1,1,1,1,1,1,1]
.LBB4_816:                              # =>This Inner Loop Header: Depth=1
	vmovq	xmm3, qword ptr [rcx + rsi]     # xmm3 = mem[0],zero
	vmovq	xmm4, qword ptr [rcx + rsi + 8] # xmm4 = mem[0],zero
	vmovq	xmm5, qword ptr [rcx + rsi + 16] # xmm5 = mem[0],zero
	vmovq	xmm6, qword ptr [rcx + rsi + 24] # xmm6 = mem[0],zero
	vpcmpeqb	xmm3, xmm3, xmm0
	vpxor	xmm3, xmm3, xmm1
	vpmovzxbd	ymm3, xmm3              # ymm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero,xmm3[4],zero,zero,zero,xmm3[5],zero,zero,zero,xmm3[6],zero,zero,zero,xmm3[7],zero,zero,zero
	vpand	ymm3, ymm3, ymm2
	vcvtdq2ps	ymm3, ymm3
	vpcmpeqb	xmm4, xmm4, xmm0
	vpxor	xmm4, xmm4, xmm1
	vpmovzxbd	ymm4, xmm4              # ymm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero,xmm4[4],zero,zero,zero,xmm4[5],zero,zero,zero,xmm4[6],zero,zero,zero,xmm4[7],zero,zero,zero
	vpand	ymm4, ymm4, ymm2
	vcvtdq2ps	ymm4, ymm4
	vpcmpeqb	xmm5, xmm5, xmm0
	vpxor	xmm5, xmm5, xmm1
	vpmovzxbd	ymm5, xmm5              # ymm5 = xmm5[0],zero,zero,zero,xmm5[1],zero,zero,zero,xmm5[2],zero,zero,zero,xmm5[3],zero,zero,zero,xmm5[4],zero,zero,zero,xmm5[5],zero,zero,zero,xmm5[6],zero,zero,zero,xmm5[7],zero,zero,zero
	vpand	ymm5, ymm5, ymm2
	vcvtdq2ps	ymm5, ymm5
	vpcmpeqb	xmm6, xmm6, xmm0
	vpxor	xmm6, xmm6, xmm1
	vpmovzxbd	ymm6, xmm6              # ymm6 = xmm6[0],zero,zero,zero,xmm6[1],zero,zero,zero,xmm6[2],zero,zero,zero,xmm6[3],zero,zero,zero,xmm6[4],zero,zero,zero,xmm6[5],zero,zero,zero,xmm6[6],zero,zero,zero,xmm6[7],zero,zero,zero
	vpand	ymm6, ymm6, ymm2
	vcvtdq2ps	ymm6, ymm6
	vmovups	ymmword ptr [r8 + 4*rsi], ymm3
	vmovups	ymmword ptr [r8 + 4*rsi + 32], ymm4
	vmovups	ymmword ptr [r8 + 4*rsi + 64], ymm5
	vmovups	ymmword ptr [r8 + 4*rsi + 96], ymm6
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_816
# %bb.817:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_818
.LBB4_834:
	mov	edx, eax
	and	edx, -16
	xor	esi, esi
	vxorpd	xmm0, xmm0, xmm0
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_0] # ymm1 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vbroadcastsd	ymm2, qword ptr [rip + .LCPI4_1] # ymm2 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_835:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm3, ymmword ptr [rcx + 8*rsi]
	vmovupd	ymm4, ymmword ptr [rcx + 8*rsi + 32]
	vmovupd	ymm5, ymmword ptr [rcx + 8*rsi + 64]
	vmovupd	ymm6, ymmword ptr [rcx + 8*rsi + 96]
	vcmpunordpd	ymm7, ymm3, ymm0
	vcmpunordpd	ymm8, ymm4, ymm0
	vcmpunordpd	ymm9, ymm5, ymm0
	vcmpunordpd	ymm10, ymm6, ymm0
	vandpd	ymm11, ymm3, ymm1
	vorpd	ymm11, ymm11, ymm2
	vandpd	ymm12, ymm4, ymm1
	vorpd	ymm12, ymm12, ymm2
	vandpd	ymm13, ymm5, ymm1
	vorpd	ymm13, ymm13, ymm2
	vandpd	ymm14, ymm6, ymm1
	vorpd	ymm14, ymm14, ymm2
	vcmpneqpd	ymm15, ymm3, ymm0
	vandpd	ymm11, ymm15, ymm11
	vcmpneqpd	ymm15, ymm4, ymm0
	vandpd	ymm12, ymm15, ymm12
	vcmpneqpd	ymm15, ymm5, ymm0
	vandpd	ymm13, ymm15, ymm13
	vcmpneqpd	ymm15, ymm6, ymm0
	vandpd	ymm14, ymm15, ymm14
	vblendvpd	ymm3, ymm11, ymm3, ymm7
	vblendvpd	ymm4, ymm12, ymm4, ymm8
	vblendvpd	ymm5, ymm13, ymm5, ymm9
	vblendvpd	ymm6, ymm14, ymm6, ymm10
	vcvttpd2dq	xmm3, ymm3
	vpackusdw	xmm3, xmm3, xmm3
	vpackuswb	xmm3, xmm3, xmm3
	vcvttpd2dq	xmm4, ymm4
	vpackusdw	xmm4, xmm4, xmm4
	vpackuswb	xmm4, xmm4, xmm4
	vcvttpd2dq	xmm5, ymm5
	vpunpckldq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0],xmm3[1],xmm4[1]
	vpackusdw	xmm4, xmm5, xmm5
	vcvttpd2dq	xmm5, ymm6
	vpackuswb	xmm4, xmm4, xmm4
	vpackusdw	xmm5, xmm5, xmm5
	vpackuswb	xmm5, xmm5, xmm5
	vpunpckldq	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0],xmm4[1],xmm5[1]
	vpunpcklqdq	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vmovdqu	xmmword ptr [r8 + rsi], xmm3
	add	rsi, 16
	cmp	rdx, rsi
	jne	.LBB4_835
# %bb.836:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_837
.LBB4_842:
	mov	edx, eax
	and	edx, -32
	xor	esi, esi
	vxorps	xmm0, xmm0, xmm0
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI4_6] # ymm1 = [1,1,1,1,1,1,1,1]
.LBB4_843:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm2, ymmword ptr [rcx + 4*rsi]
	vmovups	ymm3, ymmword ptr [rcx + 4*rsi + 32]
	vmovups	ymm4, ymmword ptr [rcx + 4*rsi + 64]
	vmovups	ymm5, ymmword ptr [rcx + 4*rsi + 96]
	vcmpordps	ymm6, ymm2, ymm0
	vcmpordps	ymm7, ymm3, ymm0
	vcmpordps	ymm8, ymm4, ymm0
	vcmpordps	ymm9, ymm5, ymm0
	vpsrad	ymm10, ymm2, 31
	vpor	ymm10, ymm10, ymm1
	vpsrad	ymm11, ymm3, 31
	vpor	ymm11, ymm11, ymm1
	vpsrad	ymm12, ymm4, 31
	vpor	ymm12, ymm12, ymm1
	vpsrad	ymm13, ymm5, 31
	vpor	ymm13, ymm13, ymm1
	vcvtdq2ps	ymm10, ymm10
	vcvtdq2ps	ymm11, ymm11
	vcvtdq2ps	ymm12, ymm12
	vcvtdq2ps	ymm13, ymm13
	vcmpneqps	ymm14, ymm2, ymm0
	vandps	ymm10, ymm14, ymm10
	vcmpneqps	ymm14, ymm3, ymm0
	vandps	ymm11, ymm14, ymm11
	vcmpneqps	ymm14, ymm4, ymm0
	vandps	ymm12, ymm14, ymm12
	vcmpneqps	ymm14, ymm5, ymm0
	vblendvps	ymm2, ymm2, ymm10, ymm6
	vblendvps	ymm3, ymm3, ymm11, ymm7
	vblendvps	ymm4, ymm4, ymm12, ymm8
	vandps	ymm6, ymm14, ymm13
	vblendvps	ymm5, ymm5, ymm6, ymm9
	vcvttps2dq	ymm2, ymm2
	vextracti128	xmm6, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm6
	vcvttps2dq	ymm3, ymm3
	vextracti128	xmm6, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm6
	vcvttps2dq	ymm4, ymm4
	vextracti128	xmm6, ymm4, 1
	vpackssdw	xmm4, xmm4, xmm6
	vcvttps2dq	ymm5, ymm5
	vextracti128	xmm6, ymm5, 1
	vpackssdw	xmm5, xmm5, xmm6
	vinserti128	ymm4, ymm4, xmm5, 1
	vpackuswb	ymm4, ymm4, ymm0
	vinserti128	ymm2, ymm2, xmm3, 1
	vpackuswb	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm2, ymm2, ymm4        # ymm2 = ymm2[0],ymm4[0],ymm2[2],ymm4[2]
	vpermq	ymm2, ymm2, 216                 # ymm2 = ymm2[0,2,1,3]
	vmovdqu	ymmword ptr [r8 + rsi], ymm2
	add	rsi, 32
	cmp	rdx, rsi
	jne	.LBB4_843
# %bb.844:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_845
.LBB4_849:
	vmovq	xmm0, qword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero
.LBB4_850:
	jle	.LBB4_852
# %bb.851:
	vmovq	xmm0, qword ptr [rip + .LCPI4_1] # xmm0 = mem[0],zero
.LBB4_852:
	vmovq	qword ptr [r8 + 8*rdx], xmm0
	or	rdx, 1
.LBB4_853:
	add	rsi, rax
	je	.LBB4_938
# %bb.854:
	vmovsd	xmm0, qword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero
	vmovsd	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = mem[0],zero
	jmp	.LBB4_856
.LBB4_855:                              #   in Loop: Header=BB4_856 Depth=1
	vmovsd	qword ptr [r8 + 8*rdx + 8], xmm3
	add	rdx, 2
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_856:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovapd	xmm2, xmm0
	jne	.LBB4_857
# %bb.860:                              #   in Loop: Header=BB4_856 Depth=1
	vxorpd	xmm2, xmm2, xmm2
	vmovapd	xmm3, xmm1
	jle	.LBB4_861
.LBB4_858:                              #   in Loop: Header=BB4_856 Depth=1
	vmovsd	qword ptr [r8 + 8*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovapd	xmm2, xmm0
	jne	.LBB4_859
.LBB4_862:                              #   in Loop: Header=BB4_856 Depth=1
	vxorpd	xmm2, xmm2, xmm2
	vmovapd	xmm3, xmm1
	jg	.LBB4_855
	jmp	.LBB4_863
.LBB4_857:                              #   in Loop: Header=BB4_856 Depth=1
	vmovapd	xmm3, xmm1
	jg	.LBB4_858
.LBB4_861:                              #   in Loop: Header=BB4_856 Depth=1
	vmovapd	xmm3, xmm2
	vmovsd	qword ptr [r8 + 8*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovapd	xmm2, xmm0
	je	.LBB4_862
.LBB4_859:                              #   in Loop: Header=BB4_856 Depth=1
	vmovapd	xmm3, xmm1
	jg	.LBB4_855
.LBB4_863:                              #   in Loop: Header=BB4_856 Depth=1
	vmovapd	xmm3, xmm2
	jmp	.LBB4_855
.LBB4_864:
	vmovd	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
.LBB4_865:
	jle	.LBB4_867
# %bb.866:
	vmovd	xmm0, dword ptr [rip + .LCPI4_9] # xmm0 = mem[0],zero,zero,zero
.LBB4_867:
	vmovd	dword ptr [r8 + 4*rdx], xmm0
	or	rdx, 1
.LBB4_868:
	add	rsi, rax
	je	.LBB4_938
# %bb.869:
	vmovss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	vmovss	xmm1, dword ptr [rip + .LCPI4_9] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_871
.LBB4_870:                              #   in Loop: Header=BB4_871 Depth=1
	vmovss	dword ptr [r8 + 4*rdx + 4], xmm3
	add	rdx, 2
	cmp	rax, rdx
	je	.LBB4_938
.LBB4_871:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	vmovaps	xmm2, xmm0
	jne	.LBB4_872
# %bb.875:                              #   in Loop: Header=BB4_871 Depth=1
	vxorps	xmm2, xmm2, xmm2
	vmovaps	xmm3, xmm1
	jle	.LBB4_876
.LBB4_873:                              #   in Loop: Header=BB4_871 Depth=1
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovaps	xmm2, xmm0
	jne	.LBB4_874
.LBB4_877:                              #   in Loop: Header=BB4_871 Depth=1
	vxorps	xmm2, xmm2, xmm2
	vmovaps	xmm3, xmm1
	jg	.LBB4_870
	jmp	.LBB4_878
.LBB4_872:                              #   in Loop: Header=BB4_871 Depth=1
	vmovaps	xmm3, xmm1
	jg	.LBB4_873
.LBB4_876:                              #   in Loop: Header=BB4_871 Depth=1
	vmovaps	xmm3, xmm2
	vmovss	dword ptr [r8 + 4*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	vmovaps	xmm2, xmm0
	je	.LBB4_877
.LBB4_874:                              #   in Loop: Header=BB4_871 Depth=1
	vmovaps	xmm3, xmm1
	jg	.LBB4_870
.LBB4_878:                              #   in Loop: Header=BB4_871 Depth=1
	vmovaps	xmm3, xmm2
	jmp	.LBB4_870
.LBB4_879:
	xor	esi, esi
.LBB4_880:
	test	r9b, 1
	je	.LBB4_882
# %bb.881:
	vmovupd	ymm0, ymmword ptr [rcx + 8*rsi]
	vxorpd	xmm1, xmm1, xmm1
	vcmpunordpd	ymm2, ymm0, ymm1
	vbroadcastsd	ymm3, qword ptr [rip + .LCPI4_0] # ymm3 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vandpd	ymm3, ymm0, ymm3
	vbroadcastsd	ymm4, qword ptr [rip + .LCPI4_1] # ymm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	vorpd	ymm3, ymm4, ymm3
	vcmpneqpd	ymm1, ymm0, ymm1
	vandpd	ymm1, ymm1, ymm3
	vblendvpd	ymm0, ymm1, ymm0, ymm2
	vbroadcastsd	ymm1, qword ptr [rip + .LCPI4_4] # ymm1 = [2.147483648E+9,2.147483648E+9,2.147483648E+9,2.147483648E+9]
	vcmpltpd	ymm2, ymm0, ymm1
	vextractf128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vsubpd	ymm1, ymm0, ymm1
	vcvttpd2dq	xmm1, ymm1
	vbroadcastss	xmm3, dword ptr [rip + .LCPI4_5] # xmm3 = [2147483648,2147483648,2147483648,2147483648]
	vcvttpd2dq	xmm0, ymm0
	vxorpd	xmm1, xmm1, xmm3
	vblendvps	xmm0, xmm1, xmm0, xmm2
	vmovups	xmmword ptr [r8 + 4*rsi], xmm0
.LBB4_882:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_883:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_884:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	rsi, xmm3
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_884
	jmp	.LBB4_938
.LBB4_885:
	xor	esi, esi
.LBB4_886:
	test	r9b, 1
	je	.LBB4_888
# %bb.887:
	vmovups	ymm0, ymmword ptr [rcx + 4*rsi]
	vxorps	xmm1, xmm1, xmm1
	vcmpordps	ymm2, ymm0, ymm1
	vpsrad	ymm3, ymm0, 31
	vpbroadcastd	ymm4, dword ptr [rip + .LCPI4_6] # ymm4 = [1,1,1,1,1,1,1,1]
	vpor	ymm3, ymm3, ymm4
	vcvtdq2ps	ymm3, ymm3
	vcmpneqps	ymm1, ymm0, ymm1
	vandps	ymm1, ymm1, ymm3
	vblendvps	ymm0, ymm0, ymm1, ymm2
	vbroadcastss	ymm1, dword ptr [rip + .LCPI4_8] # ymm1 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	vcmpltps	ymm2, ymm0, ymm1
	vsubps	ymm1, ymm0, ymm1
	vcvttps2dq	ymm1, ymm1
	vbroadcastss	ymm3, dword ptr [rip + .LCPI4_5] # ymm3 = [2147483648,2147483648,2147483648,2147483648,2147483648,2147483648,2147483648,2147483648]
	vxorps	ymm1, ymm1, ymm3
	vcvttps2dq	ymm0, ymm0
	vblendvps	ymm0, ymm1, ymm0, ymm2
	vmovups	ymmword ptr [r8 + 4*rsi], ymm0
.LBB4_888:
	cmp	rdx, rax
	je	.LBB4_938
.LBB4_889:
	vpxor	xmm0, xmm0, xmm0
.LBB4_890:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_892
# %bb.891:                              #   in Loop: Header=BB4_890 Depth=1
	vmovmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm2, xmm8, esi
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_892:                              #   in Loop: Header=BB4_890 Depth=1
	vcvttss2si	rsi, xmm1
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_890
	jmp	.LBB4_938
.LBB4_893:
	xor	edi, edi
.LBB4_894:
	test	r9b, 1
	je	.LBB4_896
# %bb.895:
	vmovupd	ymm0, ymmword ptr [rcx + 8*rdi]
	vxorpd	xmm1, xmm1, xmm1
	vcmpunordpd	ymm2, ymm0, ymm1
	vbroadcastsd	ymm3, qword ptr [rip + .LCPI4_0] # ymm3 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vandpd	ymm3, ymm0, ymm3
	vbroadcastsd	ymm4, qword ptr [rip + .LCPI4_1] # ymm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	vorpd	ymm3, ymm4, ymm3
	vcmpneqpd	ymm1, ymm0, ymm1
	vandpd	ymm1, ymm1, ymm3
	vblendvpd	ymm1, ymm1, ymm0, ymm2
	vmovsd	xmm0, qword ptr [rip + .LCPI4_3] # xmm0 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rax, xmm2
	xor	rax, r11
	vcvttsd2si	rdx, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdx, rax
	vpermilpd	xmm2, xmm1, 1           # xmm2 = xmm1[1,0]
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rax, xmm3
	xor	rax, r11
	vcvttsd2si	rbx, xmm2
	vucomisd	xmm2, xmm0
	vmovq	xmm2, rdx
	cmovae	rbx, rax
	vmovq	xmm3, rbx
	vextractf128	xmm1, ymm1, 1
	vsubsd	xmm4, xmm1, xmm0
	vcvttsd2si	rax, xmm4
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	xor	rax, r11
	vcvttsd2si	rdx, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdx, rax
	vpermilpd	xmm1, xmm1, 1           # xmm1 = xmm1[1,0]
	vsubsd	xmm3, xmm1, xmm0
	vcvttsd2si	rax, xmm3
	vmovq	xmm3, rdx
	xor	rax, r11
	vcvttsd2si	rdx, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdx, rax
	vmovq	xmm0, rdx
	vpunpcklqdq	xmm0, xmm3, xmm0        # xmm0 = xmm3[0],xmm0[0]
	vmovdqu	xmmword ptr [r8 + 8*rdi + 16], xmm0
	vmovdqu	xmmword ptr [r8 + 8*rdi], xmm2
.LBB4_896:
	cmp	rsi, r10
	je	.LBB4_938
.LBB4_897:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
	vmovsd	xmm3, qword ptr [rip + .LCPI4_3] # xmm3 = mem[0],zero
.LBB4_898:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm4, qword ptr [rcx + 8*rsi]   # xmm4 = mem[0],zero
	vandpd	xmm5, xmm4, xmm0
	vorpd	xmm5, xmm1, xmm5
	vcmpeqsd	xmm6, xmm4, xmm2
	vandnpd	xmm5, xmm6, xmm5
	vcmpunordsd	xmm6, xmm4, xmm4
	vblendvpd	xmm4, xmm5, xmm4, xmm6
	vsubsd	xmm5, xmm4, xmm3
	vcvttsd2si	rax, xmm5
	xor	rax, r11
	vcvttsd2si	rdx, xmm4
	vucomisd	xmm4, xmm3
	cmovae	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	add	rsi, 1
	cmp	r10, rsi
	jne	.LBB4_898
	jmp	.LBB4_938
.LBB4_899:
	xor	esi, esi
.LBB4_900:
	test	r9b, 1
	je	.LBB4_902
# %bb.901:
	vmovups	xmm0, xmmword ptr [rcx + 4*rsi]
	vpxor	xmm1, xmm1, xmm1
	vcmpordps	xmm2, xmm0, xmm1
	vpsrad	xmm3, xmm0, 31
	vpbroadcastd	xmm4, dword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	vpor	xmm3, xmm3, xmm4
	vcvtdq2ps	xmm3, xmm3
	vcmpneqps	xmm1, xmm0, xmm1
	vandps	xmm1, xmm1, xmm3
	vblendvps	xmm1, xmm0, xmm1, xmm2
	vmovss	xmm0, dword ptr [rip + .LCPI4_7] # xmm0 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rax, xmm2
	movabs	r9, -9223372036854775808
	xor	rax, r9
	vcvttss2si	rbx, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rbx, rax
	vmovshdup	xmm2, xmm1              # xmm2 = xmm1[1,1,3,3]
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rax, xmm3
	xor	rax, r9
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	vmovq	xmm2, rbx
	cmovae	rdi, rax
	vpermilps	xmm3, xmm1, 231         # xmm3 = xmm1[3,1,2,3]
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rax, xmm4
	vmovq	xmm4, rdi
	vpunpcklqdq	xmm2, xmm2, xmm4        # xmm2 = xmm2[0],xmm4[0]
	xor	rax, r9
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rax
	vpermilpd	xmm1, xmm1, 1           # xmm1 = xmm1[1,0]
	vsubss	xmm3, xmm1, xmm0
	vcvttss2si	rax, xmm3
	vmovq	xmm3, rdi
	xor	rax, r9
	vcvttss2si	rdi, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rdi, rax
	vmovq	xmm0, rdi
	vpunpcklqdq	xmm0, xmm0, xmm3        # xmm0 = xmm0[0],xmm3[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm0
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm2
.LBB4_902:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_903:
	vmovss	xmm0, dword ptr [rip + .LCPI4_7] # xmm0 = mem[0],zero,zero,zero
	movabs	rax, -9223372036854775808
	vpxor	xmm1, xmm1, xmm1
.LBB4_904:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm2, dword ptr [rcx + 4*rdx]   # xmm2 = mem[0],zero,zero,zero
	vucomiss	xmm2, xmm2
	jp	.LBB4_906
# %bb.905:                              #   in Loop: Header=BB4_904 Depth=1
	vmovmskps	esi, xmm2
	and	esi, 1
	neg	esi
	or	esi, 1
	vcvtsi2ss	xmm3, xmm7, esi
	vcmpeqss	xmm2, xmm2, xmm1
	vandnps	xmm2, xmm2, xmm3
.LBB4_906:                              #   in Loop: Header=BB4_904 Depth=1
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	xor	rsi, rax
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	mov	qword ptr [r8 + 8*rdx], rdi
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_904
	jmp	.LBB4_938
.LBB4_921:
	xor	edi, edi
.LBB4_922:
	test	r9b, 1
	je	.LBB4_924
# %bb.923:
	vpxor	xmm0, xmm0, xmm0
	vpcmpeqw	ymm1, ymm0, ymmword ptr [rcx + 2*rdi]
	vmovdqa	ymm2, ymmword ptr [rip + .LCPI4_17] # ymm2 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	vpcmpeqw	ymm0, ymm0, ymmword ptr [rcx + 2*rdi + 32]
	vpandn	ymm1, ymm1, ymm2
	vpandn	ymm0, ymm0, ymm2
	vmovdqu	ymmword ptr [r8 + 2*rdi], ymm1
	vmovdqu	ymmword ptr [r8 + 2*rdi + 32], ymm0
.LBB4_924:
	cmp	rdx, rax
	je	.LBB4_938
	jmp	.LBB4_925
.LBB4_929:
	xor	esi, esi
.LBB4_930:
	test	r9b, 1
	je	.LBB4_932
# %bb.931:
	vmovdqu	ymm0, ymmword ptr [rcx + 2*rsi]
	vmovdqu	ymm1, ymmword ptr [rcx + 2*rsi + 32]
	vpxor	xmm2, xmm2, xmm2
	vpcmpeqw	ymm3, ymm0, ymm2
	vpcmpeqd	ymm4, ymm4, ymm4
	vpxor	ymm3, ymm3, ymm4
	vpcmpeqw	ymm2, ymm1, ymm2
	vpxor	ymm2, ymm2, ymm4
	vmovdqa	ymm4, ymmword ptr [rip + .LCPI4_17] # ymm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	vpcmpgtw	ymm0, ymm4, ymm0
	vpcmpgtw	ymm1, ymm4, ymm1
	vpblendvb	ymm0, ymm4, ymm3, ymm0
	vpblendvb	ymm1, ymm4, ymm2, ymm1
	vmovdqu	ymmword ptr [r8 + 2*rsi], ymm0
	vmovdqu	ymmword ptr [r8 + 2*rsi + 32], ymm1
.LBB4_932:
	cmp	rdx, r11
	je	.LBB4_938
	jmp	.LBB4_933
.LBB4_907:
	xor	esi, esi
.LBB4_908:
	test	r9b, 1
	je	.LBB4_910
# %bb.909:
	vmovupd	ymm0, ymmword ptr [rcx + 8*rsi]
	vxorpd	xmm1, xmm1, xmm1
	vcmpunordpd	ymm2, ymm0, ymm1
	vbroadcastsd	ymm3, qword ptr [rip + .LCPI4_0] # ymm3 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	vandpd	ymm3, ymm0, ymm3
	vbroadcastsd	ymm4, qword ptr [rip + .LCPI4_1] # ymm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	vorpd	ymm3, ymm4, ymm3
	vcmpneqpd	ymm1, ymm0, ymm1
	vandpd	ymm1, ymm1, ymm3
	vblendvpd	ymm0, ymm1, ymm0, ymm2
	vcvttsd2si	rax, xmm0
	vmovq	xmm1, rax
	vpermilpd	xmm2, xmm0, 1           # xmm2 = xmm0[1,0]
	vcvttsd2si	rax, xmm2
	vmovq	xmm2, rax
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vextractf128	xmm0, ymm0, 1
	vcvttsd2si	rax, xmm0
	vmovq	xmm2, rax
	vpermilpd	xmm0, xmm0, 1           # xmm0 = xmm0[1,0]
	vcvttsd2si	rax, xmm0
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm2, xmm0        # xmm0 = xmm2[0],xmm0[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm0
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm1
.LBB4_910:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_911:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI4_2] # xmm0 = [-0.0E+0,-0.0E+0]
	vmovddup	xmm1, qword ptr [rip + .LCPI4_1] # xmm1 = [1.0E+0,1.0E+0]
                                        # xmm1 = mem[0,0]
	vxorpd	xmm2, xmm2, xmm2
.LBB4_912:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	vandpd	xmm4, xmm3, xmm0
	vorpd	xmm4, xmm1, xmm4
	vcmpeqsd	xmm5, xmm3, xmm2
	vandnpd	xmm4, xmm5, xmm4
	vcmpunordsd	xmm5, xmm3, xmm3
	vblendvpd	xmm3, xmm4, xmm3, xmm5
	vcvttsd2si	rax, xmm3
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_912
	jmp	.LBB4_938
.LBB4_913:
	xor	esi, esi
.LBB4_914:
	test	r9b, 1
	je	.LBB4_916
# %bb.915:
	vmovups	xmm0, xmmword ptr [rcx + 4*rsi]
	vpxor	xmm1, xmm1, xmm1
	vcmpordps	xmm2, xmm0, xmm1
	vpsrad	xmm3, xmm0, 31
	vpbroadcastd	xmm4, dword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	vpor	xmm3, xmm3, xmm4
	vcvtdq2ps	xmm3, xmm3
	vcmpneqps	xmm1, xmm0, xmm1
	vandps	xmm1, xmm1, xmm3
	vblendvps	xmm0, xmm0, xmm1, xmm2
	vcvttss2si	rax, xmm0
	vmovq	xmm1, rax
	vmovshdup	xmm2, xmm0              # xmm2 = xmm0[1,1,3,3]
	vcvttss2si	rax, xmm2
	vmovq	xmm2, rax
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vpermilps	xmm2, xmm0, 231         # xmm2 = xmm0[3,1,2,3]
	vcvttss2si	rax, xmm2
	vmovq	xmm2, rax
	vpermilpd	xmm0, xmm0, 1           # xmm0 = xmm0[1,0]
	vcvttss2si	rax, xmm0
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm0, xmm2        # xmm0 = xmm0[0],xmm2[0]
	vmovdqu	xmmword ptr [r8 + 8*rsi + 16], xmm0
	vmovdqu	xmmword ptr [r8 + 8*rsi], xmm1
.LBB4_916:
	cmp	rdx, r10
	je	.LBB4_938
.LBB4_917:
	vxorps	xmm0, xmm0, xmm0
.LBB4_918:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	vucomiss	xmm1, xmm1
	jp	.LBB4_920
# %bb.919:                              #   in Loop: Header=BB4_918 Depth=1
	vmovmskps	eax, xmm1
	and	eax, 1
	neg	eax
	or	eax, 1
	vcvtsi2ss	xmm2, xmm6, eax
	vcmpeqss	xmm1, xmm1, xmm0
	vandnps	xmm1, xmm1, xmm2
.LBB4_920:                              #   in Loop: Header=BB4_918 Depth=1
	vcvttss2si	rax, xmm1
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_918
.LBB4_938:
	lea	rsp, [rbp - 16]
	pop	rbx
	pop	r14
	pop	rbp
	vzeroupper
	ret
.Lfunc_end4:
	.size	arithmetic_unary_diff_type_avx2, .Lfunc_end4-arithmetic_unary_diff_type_avx2
                                        # -- End function
	.ident	"clang version 11.1.0"
	.section	".note.GNU-stack","",@progbits
	.addrsig
